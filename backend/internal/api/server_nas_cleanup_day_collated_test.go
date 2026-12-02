package api

import (
	"context"
	"strings"
	"testing"
	"time"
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
	exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,sha256) VALUES('stoarama','k','e',100,'media',repeat('c',64))`)
	if _, _, err := dayCheck(ctx, pool, unit); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("a delivery hold did not keep the collated day: %v", err)
	}
}
