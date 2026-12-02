package api

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

// A collated delivery day is names mode at exactly joined/<folder>/<Month>/<DD-Weekday>:
// every named output must be catalogued there for the stream and date at its
// exact size, and a delivery hold keeps the whole unit.
func TestNASCleanupDayCollatedUnitIsExactNames(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	d := dayDate("2026-09-12")
	rel := dayPlazaDir(dayFixtureFolder, d)
	dir := "joined/" + rel
	name := strings.TrimSuffix(dayPlazaName(d, "10"), ".mp4") + "_part_01_101000-102000.mp4"
	at := dayAt("2026-09-12", "101000")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`SET LOCAL session_replication_role=replica`, nil},
		{`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,
 manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(1,'b__recording-30__date-2026-09-12__hour-10__generation-2','b',2,30,'2026-09-12',10,'collated','m1',repeat('a',64),'{}',1,1,0,0,0)`, nil},
		{`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES(7,1,1,1,'joined/b/objects/'||repeat('c',64)||'.mp4',$1,100,repeat('c',64),$2,$3,ARRAY[1::bigint],now())`, []any{rel + "/" + name, at, at.Add(10 * time.Minute)}},
	} {
		if _, err = tx.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	unit := dayNamed(nasCleanupDayUnit{RelativeDir: dir, LocalDate: "2026-09-12", StreamID: 3}, nasCleanupDayName{Name: name, SizeBytes: 100})
	if files, size, err := dayCheck(ctx, pool, unit); err != nil || files != 1 || size != 100 {
		t.Fatalf("collated day: %d files %d bytes %v", files, size, err)
	}
	if mode := cleanupDayModeOfStream(3, nasCleanupDayStatusUnit{nasCleanupDayUnit: unit}); mode != nasCleanupDayNames {
		t.Fatalf("collated day mode %q, want names", mode)
	}
	for label, bad := range map[string]nasCleanupDayUnit{
		"resized name":  dayNamed(unit, nasCleanupDayName{Name: name, SizeBytes: 99}),
		"unknown name":  dayNamed(unit, nasCleanupDayName{Name: strings.Replace(name, "_part_01_", "_part_02_", 1), SizeBytes: 100}),
		"nested folder": dayNamed(nasCleanupDayUnit{RelativeDir: "joined/" + dayFixtureFolder + "/x/" + strings.TrimPrefix(rel, dayFixtureFolder+"/"), LocalDate: "2026-09-12", StreamID: 3}, nasCleanupDayName{Name: name, SizeBytes: 100}),
		"no names":      {RelativeDir: dir, LocalDate: "2026-09-12", StreamID: 3, Files: 1, Bytes: 100},
	} {
		if _, _, err := dayCheck(ctx, pool, bad); err == nil {
			t.Errorf("%s: collated unit admitted", label)
		}
	}
	// The copy lane rewriting a named output at its canonical path keeps the
	// unit until that copy is verified.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `SET LOCAL session_replication_role=replica`); err == nil {
		_, err = tx.Exec(ctx, `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item) VALUES(13,'collated',7,repeat('a',64),repeat('b',64),'{}')`)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := dayCheck(ctx, pool, unit); err == nil || !strings.Contains(err.Error(), "in copy") {
		t.Fatalf("a collated output in copy was named: %v", err)
	}
	exec(`UPDATE nas_r2_copy_items SET state='verified' WHERE source_id=7`)
	if files, _, err := dayCheck(ctx, pool, unit); err != nil || files != 1 {
		t.Fatalf("a verified copy still held the day: %d %v", files, err)
	}
	exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,sha256) VALUES('stoarama','k','e',100,'media',repeat('c',64))`)
	if _, _, err := dayCheck(ctx, pool, unit); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("a delivery hold did not keep the collated day: %v", err)
	}
}

// A Keep Everything collated day names hundreds of outputs: their R2 proof runs
// in parallel (serially, stream 14478's 3,409-output plan outlasted the
// preparer's 300 s admission request), and one missing or resized output still
// refuses the unit.
func TestNASCleanupDayCollatedLiveProofIsParallelAndExact(t *testing.T) {
	ctx := context.Background()
	bucket := &fakeCleanupBucket{objects: map[string][]byte{}, headDelay: 20 * time.Millisecond}
	srv := httptest.NewServer(bucket)
	t.Cleanup(srv.Close)
	store, err := r2.New(ctx, r2.Config{AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "fixture", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	var outputs []cleanupDayCollatedOutput
	for i := int64(1); i <= 4*nasCleanupDayHeads; i++ {
		key := fmt.Sprintf("joined/b/objects/%d.mp4", i)
		bucket.objects[key] = []byte("media")
		outputs = append(outputs, cleanupDayCollatedOutput{id: i, key: key, size: 5})
	}
	if err := cleanupDayCollatedLive(ctx, store, outputs); err != nil {
		t.Fatalf("live outputs refused: %v", err)
	}
	if bucket.heads != len(outputs) || bucket.peakHeads < 2 || bucket.peakHeads > nasCleanupDayHeads {
		t.Fatalf("%d HEADs, peak %d concurrent; want %d HEADs at 2..%d at once", bucket.heads, bucket.peakHeads, len(outputs), nasCleanupDayHeads)
	}
	resized := append([]cleanupDayCollatedOutput{}, outputs...)
	resized[7].size = 6
	missing := append(append([]cleanupDayCollatedOutput{}, outputs...), cleanupDayCollatedOutput{id: 999, key: "joined/b/objects/gone.mp4", size: 5})
	for label, bad := range map[string][]cleanupDayCollatedOutput{"resized": resized, "missing": missing} {
		if err := cleanupDayCollatedLive(ctx, store, bad); err == nil || !strings.Contains(err.Error(), "no exact live R2 copy") {
			t.Errorf("%s output admitted: %v", label, err)
		}
	}
}
