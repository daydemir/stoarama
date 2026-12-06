package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// keV3Schema migrates a fresh schema and seeds three streams: 7 is keep-everything with a live keep-20 window
// Nov 10-30 (New York days), 8 has a window but is not keep-everything, 9 has no window row. The window view is
// replaced by a table so a test can move it.
func keV3Schema(t *testing.T) (context.Context, *pgx.ConnConfig, func(string, ...any)) {
	return keV3SchemaTo(t, "")
}

// keV3SchemaTo is keV3Schema with the migrations applied only through name (sorted), and all of them when name is "".
// A migration test builds the pre-0341 schema, populates it, then applies 0341 itself.
func keV3SchemaTo(t *testing.T, through string) (context.Context, *pgx.ConnConfig, func(string, ...any)) {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("STOARAMA_TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := fmt.Sprintf("ke_v3_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE") })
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
	dir := migrationDirThrough(t, through)
	if err := db.MigrateUp(ctx, pool, dir); err != nil {
		t.Fatal(err)
	}
	seed, err := pgx.ConnectConfig(ctx, cfg.ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { seed.Close(context.Background()) })
	exec := func(q string, args ...any) {
		t.Helper()
		for _, s := range []string{"SET session_replication_role=replica", q, "SET session_replication_role=origin"} {
			a := args
			if s != q {
				a = nil
			}
			if _, err := seed.Exec(ctx, s, a...); err != nil {
				t.Fatal(s, err)
			}
		}
	}
	exec(`DROP VIEW nas_media_keep20_effective_windows CASCADE`)
	exec(`CREATE TABLE nas_media_keep20_effective_windows(stream_id bigint, timezone text, keep_everything boolean,
 first_keep_day date, last_keep_day date)`)
	exec(`INSERT INTO nas_media_keep20_effective_windows VALUES (7,'America/New_York',true,'2026-11-10','2026-11-30'),
 (8,'America/New_York',false,'2026-11-10','2026-11-30')`)
	exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,stream_id,cron_expr)
 VALUES (70,1,1,'r70','u',7,'* * * * *'),(80,1,1,'r80','u',8,'* * * * *'),(90,1,1,'r90','u',9,'* * * * *')`)
	exec(`INSERT INTO connections(id,account_id,kind,api_key_id) VALUES (13,1,'nas_pull',1)`)
	clip := func(rec int, key, start, display string) {
		exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES ($1,1,'e','stoarama',$2,10,$3::timestamptz,$3::timestamptz,$3::timestamptz+interval '1 minute',$4)`,
			rec, key, start, display)
	}
	clip(70, "managed/k/a.mp4", "2026-10-01T14:00:00Z", "S7/October/01/a.mp4")
	clip(70, "managed/k/b.mp4", "2026-10-02T14:00:00Z", "S7/October/02/b.mp4")
	clip(70, "managed/k/eve.mp4", "2026-11-10T02:00:00Z", "S7/November/09/eve.mp4") // Nov 9 in New York: outside
	clip(70, "managed/k/live.mp4", "2026-11-10T06:00:00Z", "S7/November/10/live.mp4")
	clip(80, "managed/k/nonke.mp4", "2026-10-01T14:00:00Z", "S8/October/01/n.mp4")
	clip(90, "managed/k/nowin.mp4", "2026-10-01T14:00:00Z", "S9/October/01/w.mp4")
	clip(70, "managed/k/nas.mp4", "2026-10-03T14:00:00Z", "S7/October/03/nas.mp4")
	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (70,1,'e','stoarama','managed/k/flat.mp4',10,'2026-10-05T14:00:00Z',
 '2026-10-05T14:00:00Z','2026-10-05T14:00:00Z','S7/October/05/flat.mp4')`) // an empty interval proves no day
	exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,mode)
 VALUES (1,47,13,'kev3-day','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',$1,1,1,10,'retired')`, strings.Repeat("d", 64))
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state)
 VALUES (1,1,7,'S7/October/03','2026-10-03',1,10,'retired')`)
	return ctx, cfg.ConnConfig, exec
}

type keV3Member struct {
	key      string
	size     int64
	etag     string
	stream   int64
	from, to string
}

func keV3Record(ctx context.Context, conn *pgx.Conn, members []keV3Member, mutate func(*keV3Receipt)) error { // mutate may be nil
	return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error { return keV3RecordIn(ctx, tx, members, mutate) })
}

func keV3RecordIn(ctx context.Context, tx pgx.Tx, members []keV3Member, mutate func(*keV3Receipt)) error {
	return recordKEV3Receipt(ctx, tx, keV3Rec(members, mutate))
}

// keV3RecordStat is the stat receipt every test custody is recorded under; keV3TestStat is a later one.
const (
	keV3RecordStat = "9999999999999999999999999999999999999999999999999999999999999999"
	keV3TestStat   = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

// keV3TestAttempts attempts keys bound to the first key's custody MD5 receipt and keV3TestStat.
func keV3TestAttempts(ctx context.Context, conn *pgx.Conn, keys []string, run string) error {
	var gate string
	if err := conn.QueryRow(ctx, `SELECT coalesce(max(x.receipt_sha256), repeat('6', 64)) FROM ke_v3_custody c
 JOIN ke_v3_receipts x ON x.id = c.receipt_id WHERE c.object_key = $1`, keys[0]).Scan(&gate); err != nil {
		return err
	}
	return keV3Attempts(ctx, conn, keys, run, strings.Repeat("7", 64), gate, keV3TestStat)
}

func keV3Rec(members []keV3Member, mutate func(*keV3Receipt)) keV3Receipt {
	rec := keV3Receipt{EndpointSHA: strings.Repeat("e", 64), KEManifestSHA: strings.Repeat("1", 64),
		ManifestSHA: strings.Repeat("2", 64), WalkSHA: strings.Repeat("3", 64), WalkerSHA: strings.Repeat("4", 64),
		ReceiptSHA: fmt.Sprintf("%064x", time.Now().UnixNano()), VerifiedAt: time.Now().Add(-time.Hour),
		StatReceiptSHA: keV3RecordStat, StatWalkSHA: strings.Repeat("8", 64), StatVerifiedAt: time.Now().Add(-30 * time.Minute)}
	for _, m := range members {
		rec.Members = append(rec.Members, keV3Custody{Key: m.key, Size: m.size, ETag: m.etag, NFD: []byte(m.key),
			Stream: m.stream, FirstDay: m.from, LastDay: m.to})
	}
	if mutate != nil {
		mutate(&rec)
	}
	return rec
}

func keV3Insert(ctx context.Context, conn *pgx.Conn, rec keV3Receipt, keys, total int64, seal string) error {
	return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error { return insertKEV3Receipt(ctx, tx, rec, keys, total, seal) })
}

// keV3FreezePin sets 0337's publication freeze on the pinned generation at a fixed current.json ETag, as a test with
// no registry needs for retire attempts and waiver seals.
func keV3FreezePin(exec func(string, ...any)) {
	exec(`UPDATE publication_freeze SET frozen=true, frozen_at=now(), current_etag=repeat('e',32),
 generation=(SELECT generation FROM gss_public_generation_pin WHERE singleton)`)
}

// migrationDirThrough is the migrations directory with only the files sorted before name linked, for a test that
// applies the rest itself; name "" is the whole directory.
func migrationDirThrough(t *testing.T, name string) string {
	t.Helper()
	src := filepath.Join("..", "..", "..", "infra", "sql", "migrations")
	if name == "" {
		return src
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") || e.Name() >= name {
			continue
		}
		body, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, e.Name()), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// keV3Prior loads a migration's original CREATE FUNCTION name(...) as pg_temp.name_prior, so a later rewrite is
// compared row-for-row with the body it replaced.
func keV3Prior(ctx context.Context, t *testing.T, conn *pgx.Conn, file, name string) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "..", "..", "infra", "sql", "migrations", file))
	if err != nil {
		t.Fatal(err)
	}
	src, head := string(body), "CREATE FUNCTION "+name+"("
	i := strings.Index(src, head)
	n := strings.Index(src[max(i, 0):], "\n$$;")
	if i < 0 || n < 0 {
		t.Fatalf("%s: no CREATE FUNCTION %s", file, name)
	}
	if _, err := conn.Exec(ctx, "CREATE FUNCTION pg_temp."+name+"_prior("+src[i+len(head):i+n+len("\n$$;")]); err != nil {
		t.Fatal(err)
	}
}

func TestKEV3CustodyPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	etag := strings.Repeat("a", 32)
	a := keV3Member{"managed/k/a.mp4", 10, etag, 7, "2026-10-01", "2026-10-01"}
	eve := keV3Member{"managed/k/eve.mp4", 10, etag, 7, "2026-11-09", "2026-11-09"}
	wantErr := func(name string, err error, want string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: want %q, got %v", name, want, err)
		}
	}

	// Every NAS source names a key that is otherwise eligible: each one alone refuses it, with its exact branch label.
	// 0336's key-driven ke_v3_nas_reasons returns exactly 0334's labelled rows (0337 names ke_receipt's own receipt id
	// as its source, checked below), and ke_v3_nas_dependent exactly 0333's keys, over every clip and collated output
	// (no-waiver equivalence, R6/F1).
	// {key} is the case's key; {clip} its clip id; {out} its output id.
	keV3Prior(ctx, t, conn, "0333_ke_v3_custody.sql", "ke_v3_nas_dependent")
	keV3Prior(ctx, t, conn, "0334_ke_v3_nas_terminal.sql", "ke_v3_nas_reasons_unbounded")
	sha := strings.Repeat("c", 64)
	for _, table := range []string{"storage_survivor_reservations", "nas_cleanup_ke_source_scope", "nas_cleanup_ke_receipts"} {
		exec("ALTER TABLE " + table + " DISABLE TRIGGER ALL") // their guards need the real keep-20 view and loaders
	}
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,
 manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(1,'kev3__recording-70__date-2026-10-06__hour-10__generation-2','kev3',2,70,'2026-10-06',10,'collated','joined/kev3/manifest.json',
 repeat('a',64),'{}',1,1,0,0,0)`)
	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,clip_start_at,clip_end_at,
 display_path) VALUES (70,1,'e','stoarama','managed/n/src.mp4',10,'2026-10-06T14:00:00Z','2026-10-06T14:00:00Z','2026-10-06T14:01:00Z','S7/October/06/src.mp4')`)
	equivalent := func(name string) {
		t.Helper()
		var diff int
		if err := conn.QueryRow(ctx, `WITH k AS (SELECT array_agg(object_key) a FROM (SELECT object_key FROM recording_clips
 UNION SELECT object_key FROM recording_collation_outputs) x),
 a AS (SELECT k, reason::text, CASE WHEN reason::text = 'ke_receipt' THEN 0 ELSE source_id END FROM ke_v3_nas_reasons((SELECT a FROM k))),
 b AS (SELECT k, reason::text, CASE WHEN reason::text = 'ke_receipt' THEN 0 ELSE source_id END FROM pg_temp.ke_v3_nas_reasons_unbounded_prior((SELECT a FROM k))),
 c AS (SELECT k FROM ke_v3_nas_dependent((SELECT a FROM k))), d AS (SELECT k FROM pg_temp.ke_v3_nas_dependent_prior((SELECT a FROM k)))
 SELECT (SELECT count(*) FROM (SELECT * FROM a EXCEPT SELECT * FROM b) x) + (SELECT count(*) FROM (SELECT * FROM b EXCEPT SELECT * FROM a) y)
  + (SELECT count(*) FROM (SELECT * FROM c EXCEPT SELECT * FROM d) x) + (SELECT count(*) FROM (SELECT * FROM d EXCEPT SELECT * FROM c) y)`).Scan(&diff); err != nil || diff != 0 {
			t.Fatalf("%s: 0336's key-driven rows differ from 0333/0334's on %d rows (%v)", name, diff, err)
		}
	}
	const clipID = `(SELECT id FROM recording_clips WHERE object_key='{key}')`
	const keV3IncidentKey = "managed/acct-47/100018_Europe_Czechia_Vrchlabi_Vrchlabi_-_Nmst_T.G._Masaryka/September/15-Tuesday/" +
		"100018_Vrchlabi_-_Nmst_T.G._Masaryka_2026_September_W3_Tuesday_hour_110107.mp4"
	for i, c := range []struct {
		name, sql, want string
		output          bool // the key is a collated output (sourced from managed/n/src.mp4), not a clip
	}{
		{"plan manifest without its item", `INSERT INTO nas_cleanup_plans(account_id,connection_id,label,report_sha256,manifest,plan_sha256)
 VALUES (1,13,'p-orphan','` + sha + `','[{"object_key":"{key}"}]','` + sha + `')`, "plan_manifest", false},
		{"active copy item", `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item,state)
 VALUES (13,'raw',1,'` + sha + `','` + sha + `','{"bucket":"stoarama","object_key":"{key}"}','blocked')`, "copy_item", false},
		{"pending restore source", `INSERT INTO nas_restore_requests(connection_id,clip_id,recording_id,target,object_key,source_object_key,
 relative_path,content_type,size_bytes,sha256,label) VALUES (13,999,70,'test','nas-restore-test/x.mp4','{key}','x.mp4','video/mp4',1,'` + sha + `','r-2')`, "restore_source", false},
		{"GSS source output", `INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes) VALUES ('g','{key}',999,1)`, "gss_source_output", false},
		{"released stitch input hold", `INSERT INTO nas_stitch_r2_input_holds(hour_id,bucket,object_key,catalog_clip_id,sha256,size_bytes,etag,released_at)
 VALUES (1,'stoarama','{key}',999,'` + sha + `',1,'e',now())`, "stitch_input", false},
		{"plan source hold on its clip", `INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 1,` + clipID, "clip_source_hold", false},
		{"delivery source hold on its clip", `INSERT INTO delivery_nas_source_holds(clip_id) SELECT ` + clipID, "clip_delivery_hold", false},
		{"verified copy item with a blocked reason", `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item,state,blocked_reason)
 VALUES (13,'raw',2,'` + sha + `','` + sha + `','{"bucket":"stoarama","object_key":"{key}"}','verified','checksum_mismatch')`, "copy_item", false},
		{"permanent survivor reservation", `INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,
 sha256,etag,manifest_sha256) VALUES ('r2','stoarama','` + sha + `','{key}','collated',1,1,'` + sha + `','e','` + sha + `')`, "survivor_reservation", false},
		{"KE survivor", `INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,clip_id,source)
 VALUES (1,1,'{key}',1,'` + sha + `',1,'served')`, "ke_survivor", false},
		{"KE receipt", `INSERT INTO nas_cleanup_ke_receipts(phase,clip_id,verdict,object_key,evidence_kind) VALUES ('admission',1,'present','{key}','stitched')`, "ke_receipt", false},
		{"day GSS receipt", `INSERT INTO nas_cleanup_day_gss_receipts(phase,clip_id,verdict,object_key) VALUES ('admission',1,'present','{key}')`, "day_gss_receipt", false},
		{"served copy source", `INSERT INTO nas_r2_served_copy_sources(bucket,object_key) VALUES ('stoarama','{key}')`, "served_copy_source", false},
		// The incident roster is 0202's constant view: these cases take its pinned key and ids.
		{"incident roster key", `UPDATE recording_clips SET object_key='` + keV3IncidentKey + `' WHERE object_key='{key}'`, "incident_roster", false},
		{"incident clip", `UPDATE recording_clips SET id=296368 WHERE object_key='{key}'`, "clip_incident_source", false}, // and clip_incident_file
		{"incident output", `UPDATE recording_collation_outputs SET id=152088 WHERE object_key='{key}'`, "held_output_incident", true},
		{"cleanup item", `INSERT INTO nas_cleanup_items(plan_id,ordinal,item) VALUES (1,9,'{"object_key":"{key}"}')`, "cleanup_item", false},
		{"pending original restore", `INSERT INTO nas_restore_requests(connection_id,clip_id,recording_id,target,object_key,source_object_key,
 relative_path,content_type,size_bytes,sha256,label) VALUES (13,999,70,'original','{key}','{key}','y.mp4','video/mp4',1,'` + sha + `','r-3')`, "restore_request", false}, // and its restore_source
		{"KE source scope on its clip", `INSERT INTO nas_cleanup_ke_source_scope(clip_id,survivor_load_id,recording_id,stream_id,local_date,size_bytes,sha256,relative_path)
 SELECT ` + clipID + `,1,70,7,'2026-10-06',10,'` + sha + `','x'`, "clip_ke_source_scope", false},
		{"GSS source hold on its clip", `INSERT INTO nas_cleanup_gss_source_holds(clip_id) SELECT ` + clipID, "clip_gss_source_hold", false},
		{"active restore of its clip", `INSERT INTO nas_restore_requests(connection_id,clip_id,recording_id,target,object_key,source_object_key,
 relative_path,content_type,size_bytes,sha256,label) SELECT 13,` + clipID + `,70,'test','nas-restore-test/z.mp4','managed/n/elsewhere2.mp4','z.mp4','video/mp4',1,'` + sha + `','r-4'`, "clip_restore_active", false},
		{"stitch input hold on its clip", `INSERT INTO nas_stitch_r2_input_holds(hour_id,bucket,object_key,catalog_clip_id,sha256,size_bytes,etag)
 SELECT 2,'stoarama','managed/n/elsewhere3.mp4',` + clipID + `,'` + sha + `',1,'e'`, "clip_stitch_input", false},
		{"GSS source output of its clip", `INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes) SELECT 'g','managed/n/elsewhere4.mp4',` + clipID + `,1`, "clip_gss_source_output", false},
		{"raw reserved file of its clip", `INSERT INTO nas_cleanup_plans(account_id,connection_id,label,report_sha256,manifest,plan_sha256)
 SELECT 1,13,'p-r{i}','` + sha + `',jsonb_build_array(jsonb_build_object('kind','raw','source_id',` + clipID + `)),'` + sha + `'`, "clip_reserved_file", false},
		{"collated reserved file", `INSERT INTO nas_cleanup_plans(account_id,connection_id,label,report_sha256,manifest,plan_sha256)
 SELECT 1,13,'p-c{i}','` + sha + `',jsonb_build_array(jsonb_build_object('kind','collated','source_id',{out})),'` + sha + `'`, "held_output_reserved", true},
		// F1: a collated day unit on another stream still names the output.
		{"collated day unit on another stream", `INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state)
 VALUES (1,3,8,'joined/S7/October/06/o{i}','2026-10-06',1,10,'retired')`, "day_unit", true},
		// Late: these name every later output, or every later key in S7/October/06.
		{"output of a held clip", `INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 1,id FROM recording_clips WHERE object_key='managed/n/src.mp4'`, "output_source_hold", true},
		// B1/F1: a unit in the key's directory on another day still names it (0333's dir join is never narrowed).
		{"day unit in its directory on another day", `INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state)
 VALUES (1,4,7,'S7/October/06','2026-10-07',1,10,'retired')`, "day_unit", false},
	} {
		key := fmt.Sprintf("managed/n/%d.mp4", i)
		if c.output {
			key = fmt.Sprintf("joined/kev3/objects/%064x.mp4", i)
			exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,
 source_clip_ids,r2_verified_at) SELECT 1,$2,100,$1,$3,10,repeat('c',64),'2026-10-06T14:00:00Z','2026-10-06T14:01:00Z',ARRAY[id],now()
 FROM recording_clips WHERE object_key='managed/n/src.mp4'`, key, i+1, fmt.Sprintf("S7/October/06/o%d/out.mp4", i))
		} else {
			exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (70,1,'e','stoarama',$1,10,'2026-10-06T14:00:00Z','2026-10-06T14:00:00Z',
 '2026-10-06T14:01:00Z',$2)`, key, fmt.Sprintf("S7/October/06/n%d.mp4", i))
		}
		why := func() (w *string) {
			t.Helper()
			if err := conn.QueryRow(ctx, `SELECT why FROM ke_v3_refusals(ARRAY[$1], ARRAY[7::bigint], ARRAY['2026-10-06'::date],
 ARRAY['2026-10-06'::date])`, key).Scan(&w); err != nil {
				t.Fatal(err)
			}
			return w
		}
		if w := why(); w != nil {
			t.Fatalf("%s: refused before its NAS row: %s", c.name, *w)
		}
		exec(strings.NewReplacer("{key}", key, "{i}", fmt.Sprint(i),
			"{out}", fmt.Sprintf("(SELECT id FROM recording_collation_outputs WHERE object_key='%s')", key)).Replace(c.sql))
		if strings.Contains(c.sql, keV3IncidentKey) {
			key = keV3IncidentKey
		}
		if w := why(); w == nil || *w != c.want {
			t.Fatalf("%s: not refused as %s: %v", c.name, c.want, w)
		}
		equivalent(c.name)
	}
	// Refusals at record: every live reason, before anything is sealed.
	for _, c := range []struct {
		m    keV3Member
		want string
	}{
		{keV3Member{"managed/k/live.mp4", 10, etag, 7, "2026-11-10", "2026-11-10"}, "live_keep20_window"},
		{keV3Member{"managed/k/nonke.mp4", 10, etag, 8, "2026-10-01", "2026-10-01"}, "not_keep_everything"},
		{keV3Member{"managed/k/nowin.mp4", 10, etag, 9, "2026-10-01", "2026-10-01"}, "no_window_row"},
		{keV3Member{"managed/k/nas.mp4", 10, etag, 7, "2026-10-03", "2026-10-03"}, "day_unit"},
		{keV3Member{"managed/k/none.mp4", 10, etag, 7, "2026-10-01", "2026-10-01"}, "no_identity"},
		{keV3Member{"managed/k/b.mp4", 10, etag, 7, "2026-10-01", "2026-10-01"}, "identity_changed"},
		{keV3Member{"managed/k/b.mp4", 10, etag, 8, "2026-10-02", "2026-10-02"}, "identity_changed"},
		{keV3Member{"managed/k/flat.mp4", 10, etag, 7, "2026-10-05", "2026-10-05"}, "bad_interval"},
	} {
		wantErr(c.m.key, keV3Record(ctx, conn, []keV3Member{c.m}, nil), c.want)
	}
	exec(`INSERT INTO r2_owner_keep_prefixes(bucket,prefix,decision) VALUES ('stoarama','managed/hold/','test')`)
	wantErr("owner keep", keV3Record(ctx, conn, []keV3Member{{"managed/hold/b.mp4", 10, etag, 7, "2026-10-02", "2026-10-02"}}, nil), "owner_keep")

	// The seal: a wrong count, byte total or members hash refuses at commit.
	one := []keV3Custody{{Key: a.key, Size: 10, ETag: etag, NFD: []byte(a.key), Stream: 7, FirstDay: a.from, LastDay: a.to}}
	base := keV3Receipt{EndpointSHA: strings.Repeat("e", 64), KEManifestSHA: strings.Repeat("1", 64),
		ManifestSHA: strings.Repeat("2", 64), WalkSHA: strings.Repeat("3", 64), WalkerSHA: strings.Repeat("4", 64),
		ReceiptSHA: strings.Repeat("5", 64), VerifiedAt: time.Now().Add(-time.Hour), StatReceiptSHA: keV3RecordStat,
		StatWalkSHA: strings.Repeat("8", 64), StatVerifiedAt: time.Now(), Members: one}
	wantErr("count", keV3Insert(ctx, conn, base, 2, 10, keV3MembersSHA(one)), "seals their receipt")
	wantErr("bytes", keV3Insert(ctx, conn, base, 1, 11, keV3MembersSHA(one)), "seals their receipt")
	other := []keV3Custody{one[0]}
	other[0].ETag = strings.Repeat("b", 32)
	wantErr("hash", keV3Insert(ctx, conn, base, 1, 10, keV3MembersSHA(other)), "seals their receipt")
	empty := base
	empty.Members = nil
	wantErr("no members", keV3Insert(ctx, conn, empty, 1, 10, keV3MembersSHA(one)), "sealed count")
	// §V3 freshness: a receipt seals a stat refresh no older than its MD5 walk and within 24 h of the record.
	for name, mut := range map[string]func(*keV3Receipt){
		"stat older than the MD5 walk": func(r *keV3Receipt) { r.StatVerifiedAt = r.VerifiedAt.Add(-time.Second) },
		"stat older than 24 hours": func(r *keV3Receipt) {
			r.VerifiedAt, r.StatVerifiedAt = time.Now().Add(-26*time.Hour), time.Now().Add(-25*time.Hour)
		},
		"stat in the future": func(r *keV3Receipt) { r.StatVerifiedAt = time.Now().Add(time.Hour) },
	} {
		rec := base
		mut(&rec)
		wantErr(name, keV3Insert(ctx, conn, rec, 1, 10, keV3MembersSHA(one)), "needs a stat receipt")
	}
	same := base
	same.StatReceiptSHA = base.ReceiptSHA
	wantErr("stat receipt is the MD5 receipt", keV3Insert(ctx, conn, same, 1, 10, keV3MembersSHA(one)), "ke_v3_receipts_stat_sha")
	// Checking the seal early cannot open the receipt to a second statement in the same transaction.
	wantErr("extended", pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := recordKEV3Receipt(ctx, tx, base); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SET CONSTRAINTS ke_v3_receipt_seal IMMEDIATE"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO ke_v3_custody(receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,first_day,last_day)
 SELECT id,'managed/k/b.mp4',10,$1,'managed/k/b.mp4'::bytea,7,'2026-10-02','2026-10-02' FROM ke_v3_receipts`, etag)
		return err
	}), "seals their receipt")
	if err := keV3Record(ctx, conn, []keV3Member{a, eve}, nil); err != nil {
		t.Fatal("eligible keys (one a timezone boundary) refused:", err)
	}
	var receipt int64
	if err := conn.QueryRow(ctx, "SELECT id FROM ke_v3_receipts").Scan(&receipt); err != nil {
		t.Fatal(err)
	}
	// A member cannot join a sealed receipt later.
	_, err = conn.Exec(ctx, `INSERT INTO ke_v3_custody(receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,first_day,last_day)
 VALUES ($1,'managed/k/b.mp4',10,$2,'managed/k/b.mp4'::bytea,7,'2026-10-02','2026-10-02')`, receipt, etag)
	wantErr("late member", err, "seals their receipt")
	for _, q := range []string{"UPDATE ke_v3_custody SET size_bytes=11", "DELETE FROM ke_v3_custody", "TRUNCATE ke_v3_custody CASCADE",
		"UPDATE ke_v3_receipts SET keys=3", "DELETE FROM ke_v3_receipts"} {
		_, err := conn.Exec(ctx, q)
		wantErr(q, err, "append-only")
	}

	// The wire: an attempt by this run and gate is required, one per key ever, and every refusal is re-read live.
	run, list := "run-0001", strings.Repeat("7", 64)
	var gate string
	if err := conn.QueryRow(ctx, "SELECT receipt_sha256 FROM ke_v3_receipts").Scan(&gate); err != nil {
		t.Fatal(err)
	}
	admit := func(key, r, g string) error {
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		_, err = tx.Exec(ctx, "SELECT ke_v3_retire_admit($1,$2,$3,$4)", []string{key}, r, g, keV3TestStat)
		return err
	}
	wantErr("no attempt", admit(a.key, run, gate), "no attempt")
	wantErr("unfrozen attempt", keV3Attempts(ctx, conn, []string{a.key, eve.key}, run, list, gate, keV3TestStat), "need the publication freeze")
	keV3FreezePin(exec)
	// J5: an attempt binds exactly its custody's MD5 receipt and a stat receipt other than custody's.
	wantErr("other MD5 receipt", keV3Attempts(ctx, conn, []string{a.key}, run, list, strings.Repeat("6", 64), keV3TestStat), "bind its custody")
	wantErr("custody's stat receipt", keV3Attempts(ctx, conn, []string{a.key}, run, list, gate, keV3RecordStat), "bind its custody")
	wantErr("no stat receipt", pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO ke_v3_retire_attempts(custody_id,run_id,list_sha256,gate_receipt_sha256)
 SELECT id,$1,$2,$3 FROM ke_v3_custody WHERE object_key=$4`, run, list, gate, a.key)
		return err
	}), "bind its custody")
	if err := keV3Attempts(ctx, conn, []string{a.key, eve.key}, run, list, gate, keV3TestStat); err != nil {
		t.Fatal(err)
	}
	wantErr("second attempt", keV3Attempts(ctx, conn, []string{a.key}, "run-0002", list, gate, keV3TestStat), "unique")
	wantErr("other run", admit(a.key, "run-0002", gate), "no attempt")
	wantErr("other gate", admit(a.key, run, strings.Repeat("8", 64)), "no attempt")
	if err := admit(a.key, run, gate); err != nil {
		t.Fatal("eligible attempted key refused:", err)
	}
	exec(`UPDATE nas_media_keep20_effective_windows SET first_keep_day='2026-09-30' WHERE stream_id=7`)
	wantErr("window moved", admit(a.key, run, gate), "live_keep20_window")
	exec(`UPDATE nas_media_keep20_effective_windows SET first_keep_day='2026-11-10' WHERE stream_id=7`)
	exec(`UPDATE nas_media_keep20_effective_windows SET keep_everything=false WHERE stream_id=7`)
	wantErr("no longer KE", admit(a.key, run, gate), "not_keep_everything")
	exec(`UPDATE nas_media_keep20_effective_windows SET keep_everything=true WHERE stream_id=7`)
	exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,state,item) VALUES (1,1,'keep','{"object_key":"managed/k/a.mp4"}')`)
	wantErr("new NAS item", admit(a.key, run, gate), "cleanup_item")
	if err := admit(eve.key, run, gate); err != nil {
		t.Fatal(err)
	}
	endpoint := strings.Repeat("e", 64)
	wantErr("absent from another endpoint", keV3Absent(ctx, conn, []string{eve.key}, []string{run}, strings.Repeat("f", 64)), "absent rows 0")
	wantErr("absent for another run", keV3Absent(ctx, conn, []string{eve.key}, []string{"run-other"}, endpoint), "absent rows 0")
	if err := keV3Absent(ctx, conn, []string{eve.key}, []string{run}, endpoint); err != nil {
		t.Fatal(err)
	}
	wantErr("retired", admit(eve.key, run, gate), "already retired")
	wantErr("absent twice", keV3Absent(ctx, conn, []string{eve.key}, []string{run}, endpoint), "duplicate key")

	// Locks: every one is a try-lock, so a peer holding any of them makes the wire refuse, never wait.
	peer, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close(context.Background())
	locks := func() bool {
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		var ok bool
		if err := tx.QueryRow(ctx, "SELECT ke_v3_wire_locks($1)", []string{a.key, eve.key}).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !locks() {
		t.Fatal("free locks refused")
	}
	for _, q := range []string{"SELECT pg_advisory_lock(7343226011280)", "SELECT pg_advisory_lock(7343226011281)",
		"SELECT pg_advisory_lock(7343226011282)", "SELECT pg_advisory_lock(hashtext('nas_cleanup_day_lane'),13)",
		"SELECT pg_advisory_lock_shared(nas_stitch_r2_hold_lock('stoarama','managed/k/eve.mp4'))"} {
		if _, err := peer.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
		if locks() {
			t.Fatalf("held %s did not refuse", q)
		}
		if _, err := peer.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO connections(id,account_id,kind,api_key_id) VALUES (14,2,'nas_pull',2)`)
	tx, _ := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	_, err = tx.Exec(ctx, "SELECT ke_v3_wire_locks($1)", []string{a.key})
	tx.Rollback(context.Background())
	wantErr("second NAS", err, "only NAS connection 13")
	exec(`DELETE FROM connections`)
	tx, _ = conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	_, err = tx.Exec(ctx, "SELECT ke_v3_wire_locks($1)", []string{a.key})
	tx.Rollback(context.Background())
	wantErr("no NAS connection", err, "must exist")
	tx, _ = conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	_, err = tx.Exec(ctx, "SELECT ke_v3_wire_locks($1)", []string{a.key})
	tx.Rollback(context.Background())
	wantErr("isolation", err, "READ COMMITTED")
}

// keV3SQLBound is the largest key array one KE V3 NAS reason call takes (0334's ke_v3_bounded, 1,000). It is the
// database's own bound, not the record cap: retire's whole-run judge reads live waivers keV3RetirePage (1,000) keys at
// a time, and that path reaches ke_v3_nas_terminal_evidence. The record's keV3RecordMax (300) sits well inside it.
const keV3SQLBound = 1000

// TestKEV3BoundedPostgres: no KE V3 NAS reason call takes more keys than 0334's bound (Mooney, Dec 4: an unbounded
// array restarted the prod DB). Every entry point refuses keV3SQLBound+1 keys with 54000 and takes keV3SQLBound, and
// the record's own cap is the tighter one.
func TestKEV3BoundedPostgres(t *testing.T) {
	if keV3RecordMax > keV3SQLBound {
		t.Fatalf("the record cap %d is above the database bound %d", keV3RecordMax, keV3SQLBound)
	}
	ctx, cfg, _ := keV3Schema(t)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	args := func(n int) []any {
		keys, streams, days, sizes := make([]string, n), make([]int64, n), make([]string, n), make([]int64, n)
		for i := range keys {
			keys[i], streams[i], days[i], sizes[i] = fmt.Sprintf("managed/b/%d.mp4", i), 7, "2026-10-01", 10
		}
		return []any{keys, streams, days, days, sizes}
	}
	for _, q := range []string{
		`SELECT count(*) FROM ke_v3_nas_dependent($1) WHERE $2::bigint[] IS NOT NULL AND $3::text[] = $4::text[] AND $5::bigint[] IS NOT NULL`,
		`SELECT count(*) FROM ke_v3_nas_reasons($1) WHERE $2::bigint[] IS NOT NULL AND $3::text[] = $4::text[] AND $5::bigint[] IS NOT NULL`,
		`SELECT count(why) FROM ke_v3_refusals($1, $2, $3::text[]::date[], $4::text[]::date[]) WHERE $5::bigint[] IS NOT NULL`,
		`SELECT count(*) FROM ke_v3_nas_terminal_evidence($1, $2, $3::text[]::date[], $4::text[]::date[], $5)`,
	} {
		var n int
		if err := conn.QueryRow(ctx, q, args(keV3SQLBound)...).Scan(&n); err != nil {
			t.Fatalf("%d keys refused: %v\n%s", keV3SQLBound, err, q)
		}
		var pe *pgconn.PgError
		if err := conn.QueryRow(ctx, q, args(keV3SQLBound+1)...).Scan(&n); !errors.As(err, &pe) || pe.Code != "54000" {
			t.Fatalf("%d keys not refused with 54000: %v\n%s", keV3SQLBound+1, err, q)
		}
	}
	// Nested, as the seal and admit triggers call them (keys a parameter, not a folded constant), each bounded entry
	// point checks once per call, never once per scanned row (Opus r2 S1): a 50-entry manifest is 50 filtered rows.
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	for _, q := range []string{`SET LOCAL track_functions = 'all'`, `SET LOCAL session_replication_role = replica`, // no parents
		`INSERT INTO nas_cleanup_plans(account_id,connection_id,label,report_sha256,manifest,plan_sha256) SELECT 1,13,'p-bound',repeat('c',64),
 jsonb_agg(jsonb_build_object('object_key','managed/m/'||i)),repeat('c',64) FROM generate_series(1,50) i`,
		`SET LOCAL session_replication_role = origin`,
		`CREATE FUNCTION pg_temp.kev3_nested(keys text[]) RETURNS bigint LANGUAGE sql STABLE AS
 'SELECT (SELECT count(*) FROM ke_v3_nas_dependent(keys)) + (SELECT count(*) FROM ke_v3_nas_reasons(keys))'`} {
		if _, err := tx.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// The evidence checks once and reads the inlined unbounded reasons, so only its day_unit branches run (Opus r3 S1).
	var hits, calls, wrapped int64
	if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM ke_v3_nas_terminal_evidence($1, ARRAY[7,7]::bigint[],
 ARRAY['2026-10-01','2026-10-01']::date[], ARRAY['2026-10-01','2026-10-01']::date[], ARRAY[10,10]::bigint[])),
 pg_stat_get_xact_function_calls('ke_v3_bounded'::regproc), coalesce(pg_stat_get_xact_function_calls('ke_v3_nas_reasons'::regproc), 0)`,
		[]string{"managed/m/1", "managed/m/2"}).Scan(&hits, &calls, &wrapped); err != nil || calls != 1 || wrapped != 0 {
		t.Fatalf("evidence: ke_v3_bounded ran %d times, ke_v3_nas_reasons %d, want 1 and 0 (%v)", calls, wrapped, err)
	}
	if err := tx.QueryRow(ctx, `SELECT pg_temp.kev3_nested($1), pg_stat_get_xact_function_calls('ke_v3_bounded'::regproc)`,
		[]string{"managed/m/1", "managed/m/2"}).Scan(&hits, &calls); err != nil || hits != 4 || calls != 3 {
		t.Fatalf("nested bounded calls: %d hits, ke_v3_bounded ran %d times in all, want 4 and 3 (%v)", hits, calls, err)
	}
}
