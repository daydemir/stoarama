package main

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestReadNASKeepHoursRefusesBadFiles(t *testing.T) {
	const header = "stream_id\tlocal_date\tdelivery_hour\tcause\n"
	for name, body := range map[string]string{
		"empty":         "",
		"bad header":    "stream\tlocal_date\tdelivery_hour\n",
		"short row":     header + "3\t2026-09-20\n",
		"bad stream":    header + "x\t2026-09-20\t1\n",
		"bad date":      header + "3\t2026-9-20\t1\n",
		"hour 0":        header + "3\t2026-09-20\t0\n",
		"hour 13":       header + "3\t2026-09-20\t13\n",
		"duplicate row": header + "3\t2026-09-20\t1\tquarantine\n3\t2026-09-20\t01\tarchive\n",
	} {
		path := filepath.Join(t.TempDir(), "keep.tsv")
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := readNASKeepHours(path); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// TestDeferStitchedRaw: only unleased pending raw copy rows wholly inside local
// 08-19 of the stream's keep-20 timezone, outside a keep hour, are deferred;
// the dry run writes nothing, a second defer is a no-op, and reopen undoes it.
func TestDeferStitchedRaw(t *testing.T) {
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, "nas_defer_raw")
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	var stream, keStream int64
	var tz, schema string
	if err := pool.QueryRow(ctx, `SELECT stream_id,timezone,current_schema() FROM nas_media_keep20_windows WHERE NOT keep_everything ORDER BY stream_id LIMIT 1`).Scan(&stream, &tz, &schema); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT stream_id FROM nas_media_keep20_windows WHERE keep_everything AND timezone=$1 ORDER BY stream_id LIMIT 1`, tz).Scan(&keStream); err != nil {
		t.Fatal(err)
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		t.Fatal(err)
	}
	at := func(h, m int) time.Time { return time.Date(2026, 9, 20, h, m, 0, 0, loc) }

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Fixture rows skip copy admission; the moves under test run every trigger.
	if _, err = tx.Exec(ctx, `SET LOCAL session_replication_role=replica`); err != nil {
		t.Fatal(err)
	}
	ids := map[string]int64{}
	source := int64(1)
	add := func(name, kind string, streamID int64, start, end time.Time, size int64, state string, lease any) {
		data, _ := json.Marshal(api.NASR2CopyItem{Kind: api.NASR2CopyKind(kind), SourceID: source, StreamID: streamID, SizeBytes: size, StartAt: start, EndAt: end})
		var id int64
		if err := tx.QueryRow(ctx, `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item,state,lease_token) VALUES(13,$1,$2,repeat('a',64),repeat('b',64),$3,$4,$5) RETURNING id`, kind, source, data, state, lease).Scan(&id); err != nil {
			t.Fatal(name, err)
		}
		source++
		ids[name] = id
	}
	add("day", "raw", stream, at(10, 0), at(10, 5), 1, "pending", nil)
	add("ends at 20:00", "raw", stream, at(19, 55), at(20, 0), 2, "pending", nil)
	add("night", "raw", stream, at(3, 0), at(3, 5), 100, "pending", nil)
	add("straddles 08:00", "raw", stream, at(7, 58), at(8, 2), 100, "pending", nil)
	add("straddles 20:00", "raw", stream, at(19, 58), at(20, 2), 100, "pending", nil)
	add("unleased stale token", "raw", stream, at(11, 0), at(11, 5), 100, "pending", "stale")
	add("no keep-20 window", "raw", 999999999, at(11, 0), at(11, 5), 100, "pending", nil)
	add("keep hour start", "raw", stream, at(14, 0), at(14, 5), 1000, "pending", nil)
	add("keep hour end", "raw", stream, at(14, 58), at(15, 1), 1000, "pending", nil)
	add("keep hour inside", "raw", stream, at(16, 50), at(18, 10), 1000, "pending", nil)
	add("keep everything", "raw", keStream, at(11, 0), at(11, 5), 100, "pending", nil)
	add("leased", "raw", stream, at(11, 0), at(11, 5), 7, "leased", "lease")
	add("collated", "collated", stream, at(11, 0), at(11, 5), 7, "pending", nil)
	// More than one batch of daytime rows.
	if _, err = tx.Exec(ctx, `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item)
 SELECT 13,'raw',1000+n,repeat('a',64),repeat('b',64),jsonb_build_object('stream_id',$1::bigint,'size_bytes',10,'start_at',$2::timestamptz,'end_at',$2::timestamptz+interval '1 minute')
 FROM generate_series(1,$3::int) n`, stream, at(12, 0), nasCopyMoveBatch+1); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	keepFile := filepath.Join(t.TempDir(), "keep.tsv")
	if err = os.WriteFile(keepFile, []byte("stream_id\tlocal_date\tdelivery_hour\tcause\textra\n"+
		strconv.FormatInt(stream, 10)+"\t2026-09-20\t7\tquarantine\tignored\n"+
		strconv.FormatInt(stream, 10)+"\t2026-09-20\t8\tkeep_everything\n"+
		strconv.FormatInt(stream, 10)+"\t2026-09-20\t10\tquarantine\n"+
		"999999999\t2026-09-20\t4\tclock_gated\n"), 0600); err != nil {
		t.Fatal(err)
	}
	keep, err := readNASKeepHours(keepFile)
	if err != nil {
		t.Fatal(err)
	}
	states := func() map[string]string {
		out := map[string]string{}
		for name, id := range ids {
			var state string
			if err := pool.QueryRow(ctx, `SELECT state FROM nas_r2_copy_items WHERE id=$1`, id).Scan(&state); err != nil {
				t.Fatal(err)
			}
			out[name] = state
		}
		var bulk string
		if err := pool.QueryRow(ctx, `SELECT string_agg(DISTINCT state,',') FROM nas_r2_copy_items WHERE source_id>1000`).Scan(&bulk); err != nil {
			t.Fatal(err)
		}
		out["bulk"] = bulk
		return out
	}
	before := states()

	pc, err := nasR2CopyPoolConfig(os.Getenv("STOARAMA_TEST_DATABASE_URL"), false)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema
	readOnly, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()

	toDefer := nasCopyStat{Objects: nasCopyMoveBatch + 3, Bytes: 3 + 10*(nasCopyMoveBatch+1)}
	dry, err := deferStitchedRaw(ctx, readOnly, keep, false)
	want := nasStitchedRawSummary{Defer: toDefer, Kept: nasCopyStat{3, 3000}, Stay: nasCopyStat{6, 600}}
	if err != nil || dry != want {
		t.Fatalf("dry run: %+v %v, want %+v", dry, err, want)
	}
	if after := states(); !maps.Equal(before, after) {
		t.Fatalf("dry run wrote: %v", after)
	}

	applied, err := deferStitchedRaw(ctx, pool, keep, true)
	want.Deferred, want.Applied = toDefer, true
	if err != nil || applied != want {
		t.Fatalf("apply: %+v %v, want %+v", applied, err, want)
	}
	deferred := states()
	for name, state := range deferred {
		wantState := before[name]
		if name == "day" || name == "ends at 20:00" || name == "bulk" {
			wantState = "deferred"
		}
		if state != wantState {
			t.Errorf("%s: %s, want %s", name, state, wantState)
		}
	}

	again, err := deferStitchedRaw(ctx, pool, keep, true)
	if want := (nasStitchedRawSummary{Kept: nasCopyStat{3, 3000}, Stay: nasCopyStat{6, 600}, Applied: true}); err != nil || again != want {
		t.Fatalf("second defer: %+v %v, want %+v", again, err, want)
	}

	reopenDry, err := reopenDeferredRaw(ctx, readOnly, false)
	if err != nil || reopenDry != (nasDeferredRawSummary{Deferred: toDefer}) {
		t.Fatalf("reopen dry run: %+v %v", reopenDry, err)
	}
	if after := states(); !maps.Equal(deferred, after) {
		t.Fatalf("reopen dry run wrote: %v", after)
	}
	reopened, err := reopenDeferredRaw(ctx, pool, true)
	if err != nil || reopened != (nasDeferredRawSummary{Deferred: toDefer, Reopened: toDefer, Applied: true}) {
		t.Fatalf("reopen: %+v %v", reopened, err)
	}
	if after := states(); !maps.Equal(before, after) {
		t.Fatalf("reopen: %v, want %v", after, before)
	}

	// Once the 20-day window is active and has moved past a deferred row, its
	// return to pending would raise (0236's copy guard): reopen counts it and
	// leaves it deferred instead of failing.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `SET LOCAL session_replication_role=replica`); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO nas_media_keep20_epoch(connection_id) VALUES(13)`); err != nil {
		t.Fatal(err)
	}
	add("aged out", "raw", 999999999, at(11, 0), at(11, 5), 9, "deferred", nil)
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	agedOut := nasCopyStat{1, 9}
	if dry, err := reopenDeferredRaw(ctx, readOnly, false); err != nil || dry != (nasDeferredRawSummary{Deferred: agedOut, OutOfWindow: agedOut}) {
		t.Fatalf("aged-out reopen dry run: %+v %v", dry, err)
	}
	if got, err := reopenDeferredRaw(ctx, pool, true); err != nil || got != (nasDeferredRawSummary{Deferred: agedOut, OutOfWindow: agedOut, Applied: true}) {
		t.Fatalf("aged-out reopen: %+v %v", got, err)
	}
	if state := states()["aged out"]; state != "deferred" {
		t.Fatalf("aged out: %s, want deferred", state)
	}
}
