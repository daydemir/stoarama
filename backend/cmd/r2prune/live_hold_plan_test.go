package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// cleanupHoldForms is protect.sql's nas_cleanup_hold set in both its forms: the export's held-first COPY statement
// (fast for the whole export, which builds every held file once) and the wire's key-driven twin (the "-- wire: "
// comment lines psql never runs, which start from the file so a batch of keys reaches the object_key indexes). They
// must return the same rows (TestCleanupHoldTwinsPostgres).
func cleanupHoldForms(t *testing.T) (heldFirst, keyed string) {
	t.Helper()
	for _, m := range regexp.MustCompile(`(?s)COPY \((.*?)\) TO STDOUT;`).FindAllStringSubmatch(protectSQL, -1) {
		if strings.HasPrefix(m[1], "SELECT 'nas_cleanup_hold',") || strings.HasPrefix(m[1], "WITH held AS (") {
			heldFirst = m[1]
		}
	}
	if heldFirst == "" {
		t.Fatal("protect.sql has no nas_cleanup_hold COPY set")
	}
	keyed, ok := liveHoldTwins(protectSQL)["nas_cleanup_hold"]
	if !ok {
		t.Fatal("protect.sql has no nas_cleanup_hold -- wire: twin")
	}
	return heldFirst, keyed
}

// liveHoldScaleClips etc. seed the cleanup tables near prod's Dec 6 shape (1,446 plans, 353k items, 577k source
// holds, 2.2M clips, 175k outputs), large enough that building a whole hold set is the plan Postgres would pick for
// the held-first form.
const (
	liveHoldScaleClips   = 300000
	liveHoldScaleOutputs = 50000
	liveHoldScalePlans   = 1500
	liveHoldScaleEntries = 200 // manifest entries per plan
)

// The live hold check must reach the batch keys through each set's key index at every batch size the wire uses (80,
// retire's keV3BatchSize, record's keV3RecordMax), and the rewritten nas_cleanup_hold set must export exactly the
// held-first set's rows. CI asserts plans and rows, never wall-clock time; prod timing is a read-only proof per deploy.
func TestLiveHoldQueryIsKeyDrivenPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,clip_start_at,clip_end_at,
 display_path) SELECT 70,1,'e',CASE WHEN i%97=0 THEN 'other' ELSE 'stoarama' END,'managed/lh/'||i||'.mp4',10,now(),now(),now()+interval '1 minute',
 'S7/lh/'||i||'.mp4'
 FROM generate_series(1,$1::int) i`, liveHoldScaleClips)
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,
 manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(900,'lh__recording-70__date-2026-10-07__hour-10__generation-2','lh',2,70,'2026-10-07',10,'collated','joined/lh/manifest.json',
 repeat('a',64),'{}',1,1,0,0,0)`)
	exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,
 source_clip_ids,r2_verified_at) SELECT 900,i,$1::int,'joined/lh/objects/'||encode(sha256(i::text::bytea),'hex')||'.mp4','lh/'||i||'.mp4',10,
 repeat('c',64),now(),now()+interval '1 minute',ARRAY[1]::bigint[],now() FROM generate_series(1,$1::int) i`, liveHoldScaleOutputs)
	// Plans reserve raw and collated files by id (some ids name no file); every second plan is retired, and its items
	// cover two of three ordinals in every state the rule distinguishes, so missing items, issued deletes and
	// unissued ones all occur.
	exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 SELECT p,1,13,'lh-'||p,repeat('a',64),(SELECT jsonb_agg(CASE WHEN e%10=0
   THEN jsonb_build_object('kind','collated','source_id',(p*7+e)%($3::int+500)+1)
   ELSE jsonb_build_object('kind','raw','source_id',(p*197+e*13)%($2::int+5000)+1) END)
  FROM generate_series(1,$4::int) e),repeat('b',64),CASE WHEN p%2=0 THEN 'retired' ELSE 'dry_run' END
 FROM generate_series(1,$1::int) p`, liveHoldScalePlans, liveHoldScaleClips, liveHoldScaleOutputs, liveHoldScaleEntries)
	exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,item,state,delete_ever_issued)
 SELECT p,e,'{}'::jsonb,(ARRAY['pending','unverified','delete_issued','deleted','keep'])[1+(p+e)%5],(p*e)%11=0
 FROM generate_series(2,$1::int,2) p, generate_series(1,$2::int) e WHERE e%3<>0`, liveHoldScalePlans, liveHoldScaleEntries)
	exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 1+(i%$1::int),1+(i*31)%($2::int+5000)
 FROM generate_series(1,$2::int) i ON CONFLICT DO NOTHING`, liveHoldScalePlans, liveHoldScaleClips)
	exec(`ANALYZE`)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	// The export keeps the held-first form; the key-driven twin the wire runs must return exactly the same rows, with
	// raw and collated holds both present and some clips and outputs not held.
	heldFirst, keyed := cleanupHoldForms(t)
	old, cur := liveHoldRows(t, ctx, conn, heldFirst), liveHoldRows(t, ctx, conn, keyed)
	if !slices.Equal(old, cur) {
		t.Fatalf("the key-driven nas_cleanup_hold twin exports %d rows, the held-first set %d", len(cur), len(old))
	}
	raw, collated := 0, 0
	for _, k := range cur {
		if strings.HasPrefix(k, "managed/lh/") {
			raw++
		} else if strings.HasPrefix(k, "joined/lh/") {
			collated++
		}
	}
	if raw == 0 || collated == 0 || raw >= liveHoldScaleClips || collated >= liveHoldScaleOutputs {
		t.Fatalf("seed must hold some, not all, files of each kind: raw %d collated %d", raw, collated)
	}

	// The live check finds a held key and passes an unheld one, inside a batch of the wire's largest size.
	held := map[string]bool{}
	for _, k := range cur {
		held[k] = true
	}
	var free []string
	for i := 1; len(free) < keV3RecordMax; i++ {
		if k := fmt.Sprintf("managed/lh/%d.mp4", i); !held[k] && i%97 != 0 {
			free = append(free, k)
		}
	}
	if s, k := liveHold(t, ctx, conn, free); s != "" {
		t.Fatalf("unheld batch refused by %s on %s", s, k)
	}
	batch := append(slices.Clone(free[:keV3RecordMax-2]), cur[0], cur[len(cur)-1])
	if s, k := liveHold(t, ctx, conn, batch); s != "nas_cleanup_hold" || !held[k] {
		t.Fatalf("held keys in the batch were not refused: %q %q", s, k)
	}

	// The plan, with the wire's own skip pairs: at every wire batch size clips and outputs are reached through their
	// object_key indexes, and no file or cleanup table is read whole nor any manifest decoded.
	for _, n := range []int{80, keV3BatchSize, keV3RecordMax} {
		plan := liveHoldPlan(t, ctx, conn, liveHoldQuery, free[:n])
		if bad := liveHoldScans(plan); len(bad) > 0 {
			t.Fatalf("%d keys: the live hold check builds %v whole", n, bad)
		}
		for _, idx := range []string{"recording_clips_bucket_object_key_key", "r2_collation_outputs_object_key"} {
			if !slices.ContainsFunc(plan, func(p liveHoldNode) bool { return p.Index == idx }) {
				t.Fatalf("%d keys: the plan never uses %s", n, idx)
			}
		}
	}
	// The same check refuses the held-first shape even with the key filter, so it would have caught the defect.
	oldLive := "SELECT * FROM (" + heldFirst + ") q(s,k) WHERE k = ANY($1::text[])"
	if bad := liveHoldScans(liveHoldPlan(t, ctx, conn, oldLive, free[:keV3RecordMax])); !slices.Contains(bad, "manifests") {
		t.Fatalf("the held-first nas_cleanup_hold set passed the plan check: %v", bad)
	}
}

// A refusal names its cause by SQLSTATE (a cancelled check reads 57014, not a bare "unavailable"), or as a deadline,
// and never carries the driver's text.
func TestWireRefusalKeepsSQLState(t *testing.T) {
	const msg = "direct R2 delete live hold check unavailable"
	for cause, want := range map[error]string{
		fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}): msg + " (SQLSTATE 57014)",
		fmt.Errorf("query: %w", context.DeadlineExceeded):                                                                  msg + " (deadline exceeded)",
		errors.New("failed to connect: open /Users/x/.postgresql/root.crt: no such file"):                                  msg,
		nil: msg,
	} {
		if got := wireRefusal(msg, cause).Error(); got != want {
			t.Fatalf("refusal for %v reads %q, want %q", cause, got, want)
		}
	}
}

// TestCleanupHoldTwinsPinned is a tripwire: it pins the SHA-256 of the held-first form and the key-driven twin, so an
// edit to either fails until the pin is updated in the same commit, and whoever edits one reruns
// TestCleanupHoldTwinsPostgres and TestLiveHoldQueryIsKeyDrivenPostgres before moving it.
func TestCleanupHoldTwinsPinned(t *testing.T) {
	heldFirst, keyed := cleanupHoldForms(t)
	const pinned = "2b9683d52c39f7d24eb5c0b5704c7f501e02603fb781a96880e9dbd7e72da8f2"
	if got := sha256Hex([]byte(heldFirst + "\n" + keyed)); got != pinned {
		t.Fatalf("nas_cleanup_hold forms changed (held-first/twin SHA-256 %s): rerun TestCleanupHoldTwinsPostgres and "+
			"TestLiveHoldQueryIsKeyDrivenPostgres, then set pinned to %s", got, got)
	}
}

// TestCleanupHoldTwinsPostgres: the export's held-first form and the wire's key-driven twin return identical rows over
// extra seed shapes beyond the scale seed, each holding some but not all clips and outputs: long manifests, clips in
// many plans (retired and not), and retired plans with issued deletes, missing items and source holds either way.
func TestCleanupHoldTwinsPostgres(t *testing.T) {
	for _, shape := range []struct {
		name string
		seed func(exec func(string, ...any))
	}{
		{"long manifests", func(exec func(string, ...any)) {
			// About 100 plans of 3000 entries each, every tenth a collated output. Items cover two of three ordinals,
			// every other plan retired (with issued, unissued and missing items), and source holds land on some clips.
			exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) SELECT 70,1,'e',CASE WHEN i%101=0 THEN 'other' ELSE 'stoarama' END,
 'managed/tw/raw/'||i||'.mp4',10,now(),now(),now()+interval '1 minute','S7/tw/raw/'||i||'.mp4' FROM generate_series(1,$1::int) i`,
				40000)
			exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,
 status,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(901,'tw__recording-70__date-2026-10-08__hour-10__generation-2','tw',2,70,'2026-10-08',10,'collated',
 'joined/tw/manifest.json',repeat('a',64),'{}',1,1,0,0,0)`)
			exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,
 sha256,start_at,end_at,source_clip_ids,r2_verified_at) SELECT 901,i,$1::int,
 'joined/tw/objects/'||encode(sha256(i::text::bytea),'hex')||'.mp4','tw/'||i||'.mp4',10,repeat('c',64),now(),
 now()+interval '1 minute',ARRAY[1]::bigint[],now() FROM generate_series(1,$1::int) i`, 8000)
			// 3000 entries per plan, up to ordinal 3001 (long manifests), with hashed ids over the seeded files.
			exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 SELECT p,1,13,'tw-long-'||p,repeat('a',64),(SELECT jsonb_agg(CASE WHEN e%10=0
   THEN jsonb_build_object('kind','collated','source_id',1+(p*7919+e*104729)%9000)
   ELSE jsonb_build_object('kind','raw','source_id',1+(p*7919+e*104729)%45000) END ORDER BY e)
  FROM generate_series(1,3000) e),repeat('b',64),CASE WHEN p%2=0 THEN 'retired' ELSE 'dry_run' END
 FROM generate_series(1,100) p`)
			exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,item,state,delete_ever_issued)
 SELECT p,e,'{}'::jsonb,(ARRAY['pending','keep','delete_issued','unverified','deleted','media_deleted_sidecar_failed'])[1+e%6],
 (p+e)%4=0 FROM generate_series(1,100) p, generate_series(1,3000) e WHERE e%3<>0`)
			exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 1+(i%100),1+(i*31)%45001
 FROM generate_series(1,60000) i ON CONFLICT DO NOTHING`)
		}},
		{"clips in many plans", func(exec func(string, ...any)) {
			// A small source-id range: each clip and output is reserved by several plans, retired and unretired, so
			// an arm that judged a file by one plan alone would differ from the whole-set held-first form.
			exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) SELECT 70,1,'e',CASE WHEN i%113=0 THEN 'other' ELSE 'stoarama' END,
 'managed/tw/share/'||i||'.mp4',10,now(),now(),now()+interval '1 minute','S7/tw/share/'||i||'.mp4'
 FROM generate_series(1,$1::int) i`, 30000)
			exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,
 status,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(902,'tw__recording-70__date-2026-10-09__hour-10__generation-2','tw',2,70,'2026-10-09',10,'collated',
 'joined/tw/manifest2.json',repeat('a',64),'{}',1,1,0,0,0)`)
			exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,
 sha256,start_at,end_at,source_clip_ids,r2_verified_at) SELECT 902,i,$1::int,
 'joined/tw/objects/'||encode(sha256(('share-'||i)::bytea),'hex')||'.mp4','tw/share/'||i||'.mp4',10,repeat('c',64),now(),
 now()+interval '1 minute',ARRAY[1+(i%500)]::bigint[],now() FROM generate_series(1,$1::int) i`, 5000)
			exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 SELECT p,1,13,'tw-share-'||p,repeat('a',64),(SELECT jsonb_agg(CASE WHEN e%10=0
   THEN jsonb_build_object('kind','collated','source_id',1+(e*17+p)%600)
   ELSE jsonb_build_object('kind','raw','source_id',1+(e*13+p*3)%700) END ORDER BY e)
  FROM generate_series(1,400) e),repeat('b',64),CASE WHEN p%3=0 THEN 'retired' WHEN p%7=0 THEN 'paused' ELSE 'dry_run' END
 FROM generate_series(1,300) p`)
			exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,item,state,delete_ever_issued)
 SELECT p,e,'{}'::jsonb,(ARRAY['pending','keep','delete_issued'])[1+e%3],(p+e)%5=0
 FROM generate_series(1,300) p, generate_series(1,400) e WHERE e%4<>0`)
			exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 1+(i%300),1+(i*7)%760
 FROM generate_series(1,20000) i ON CONFLICT DO NOTHING`)
		}},
		{"retired plans with issued deletes", func(exec func(string, ...any)) {
			// Retired plans only, with items issued or in a post-delete state, plus missing item rows, and source holds
			// on retired plans that have and have not issued deletes.
			exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) SELECT 70,1,'e',CASE WHEN i%127=0 THEN 'other' ELSE 'stoarama' END,
 'managed/tw/ret/'||i||'.mp4',10,now(),now(),now()+interval '1 minute','S7/tw/ret/'||i||'.mp4'
 FROM generate_series(1,$1::int) i`, 30000)
			exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,
 status,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(903,'tw__recording-70__date-2026-10-10__hour-10__generation-2','tw',2,70,'2026-10-10',10,'collated',
 'joined/tw/manifest3.json',repeat('a',64),'{}',1,1,0,0,0)`)
			exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,
 sha256,start_at,end_at,source_clip_ids,r2_verified_at) SELECT 903,i,$1::int,
 'joined/tw/objects/'||encode(sha256(('ret-'||i)::bytea),'hex')||'.mp4','tw/ret/'||i||'.mp4',10,repeat('c',64),now(),
 now()+interval '1 minute',ARRAY[1+(i%400)]::bigint[],now() FROM generate_series(1,$1::int) i`, 5000)
			// Every plan retired; issued plans have issued or post-delete items, quiet ones never issued, and an eighth
			// of ordinals have no item row.
			exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 SELECT p,1,13,'tw-ret-'||p,repeat('a',64),(SELECT jsonb_agg(CASE WHEN e%10=0
   THEN jsonb_build_object('kind','collated','source_id',1+(e*19+p)%600)
   ELSE jsonb_build_object('kind','raw','source_id',1+(e*23+p*5)%900) END ORDER BY e)
  FROM generate_series(1,500) e),repeat('b',64),'retired' FROM generate_series(1,200) p`)
			exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,item,state,delete_ever_issued)
 SELECT p,e,'{}'::jsonb,
 CASE WHEN p%2=0 THEN (ARRAY['delete_issued','unverified','media_deleted_sidecar_failed','pending'])[1+e%4] ELSE 'pending' END,
 CASE WHEN p%2=0 THEN e%3=0 ELSE false END
 FROM generate_series(1,200) p, generate_series(1,500) e WHERE e%8<>0`)
			exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 1+(i%200),1+(i*11)%950
 FROM generate_series(1,30000) i ON CONFLICT DO NOTHING`)
		}},
		{"retired without an issued delete", func(exec func(string, ...any)) {
			// Arm 3's post-delete states without delete_ever_issued: a retired plan whose items are in delete_issued,
			// unverified or media_deleted_sidecar_failed but never issued a delete, and a retired plan with no issued
			// state at all, each with source holds on both. The held-first form holds both; an arm keyed on
			// delete_ever_issued alone would drop the first.
			exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) SELECT 70,1,'e',CASE WHEN i%131=0 THEN 'other' ELSE 'stoarama' END,
 'managed/tw/noissue/'||i||'.mp4',10,now(),now(),now()+interval '1 minute','S7/tw/noissue/'||i||'.mp4'
 FROM generate_series(1,$1::int) i`, 4000)
			exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,
 status,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(904,'tw__recording-70__date-2026-10-11__hour-10__generation-2','tw',2,70,'2026-10-11',10,'collated',
 'joined/tw/manifest4.json',repeat('a',64),'{}',1,1,0,0,0)`)
			exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,
 sha256,start_at,end_at,source_clip_ids,r2_verified_at) SELECT 904,i,$1::int,
 'joined/tw/objects/'||encode(sha256(('noissue-'||i)::bytea),'hex')||'.mp4','tw/noissue/'||i||'.mp4',10,repeat('c',64),now(),
 now()+interval '1 minute',ARRAY[1+(i%300)]::bigint[],now() FROM generate_series(1,$1::int) i`, 500)
			// Half the plans carry an arm 3 state and never issued; the other half carry no issued state. Both are
			// retired, so only arm 3 (and only its state list) can hold their files.
			exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 SELECT p,1,13,'tw-noissue-'||p,repeat('a',64),(SELECT jsonb_agg(CASE WHEN e%10=0
   THEN jsonb_build_object('kind','collated','source_id',1+(e*11+p)%600)
   ELSE jsonb_build_object('kind','raw','source_id',1+(e*29+p*7)%900) END ORDER BY e)
  FROM generate_series(1,120) e),repeat('b',64),'retired' FROM generate_series(1,80) p`)
			exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,item,state,delete_ever_issued)
 SELECT p,e,'{}'::jsonb,
 CASE WHEN p%2=0 THEN (ARRAY['delete_issued','unverified','media_deleted_sidecar_failed'])[1+e%3] ELSE 'deleted' END,false
 FROM generate_series(1,80) p, generate_series(1,120) e WHERE e%7<>0`)
			exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 1+(i%80),1+(i*13)%950
 FROM generate_series(1,8000) i ON CONFLICT DO NOTHING`)
		}},
	} {
		t.Run(shape.name, func(t *testing.T) {
			ctx, cfg, exec := keV3Schema(t)
			shape.seed(exec)
			exec(`ANALYZE`)
			conn, err := pgx.ConnectConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(context.Background())
			heldFirst, keyed := cleanupHoldForms(t)
			old, cur := liveHoldRows(t, ctx, conn, heldFirst), liveHoldRows(t, ctx, conn, keyed)
			if !slices.Equal(old, cur) {
				t.Fatalf("the key-driven twin exports %d rows, the held-first set %d", len(cur), len(old))
			}
			raw, collated := 0, 0
			for _, k := range cur {
				if strings.HasPrefix(k, "managed/tw/") {
					raw++
				} else if strings.HasPrefix(k, "joined/tw/") {
					collated++
				}
			}
			if raw == 0 || collated == 0 {
				t.Fatalf("seed must hold some files of each kind: raw %d collated %d", raw, collated)
			}
			var clips, outputs int
			if err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM recording_clips WHERE bucket='stoarama'),
 (SELECT count(*) FROM recording_collation_outputs)`).Scan(&clips, &outputs); err != nil {
				t.Fatal(err)
			}
			if raw >= clips || collated >= outputs {
				t.Fatalf("seed must hold some, not all, files of each kind: raw %d/%d collated %d/%d", raw, clips, collated, outputs)
			}
		})
	}
}

// TestCleanupReservedGenericPlanPostgres: nas_cleanup_file_reserved must reach nas_cleanup_manifest_keys_idx even when
// Postgres plans it generically (a prepared statement, force_generic_plan): the kind and source id are parameters, so
// the GIN probe is the only thing that narrows plans before decoding manifests.
func TestCleanupReservedGenericPlanPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	// Enough plans that a manifest-wide scan is tempting.
	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) SELECT 70,1,'e','stoarama','managed/gp/'||i||'.mp4',10,now(),now(),
 now()+interval '1 minute','S7/gp/'||i||'.mp4' FROM generate_series(1,$1::int) i`, 5000)
	exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 SELECT p,1,13,'gp-'||p,repeat('a',64),(SELECT jsonb_agg(jsonb_build_object('kind','raw','source_id',1+(e*7+p)%9000)
  ORDER BY e) FROM generate_series(1,800) e),repeat('b',64),CASE WHEN p%2=0 THEN 'retired' ELSE 'dry_run' END
 FROM generate_series(1,$1::int) p`, 800)
	exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,item,state,delete_ever_issued)
 SELECT p,e,'{}'::jsonb,'pending',(p+e)%3=0 FROM generate_series(1,800) p, generate_series(1,800) e WHERE e%2<>0`)
	exec(`ANALYZE`)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var body string
	if err := conn.QueryRow(ctx, `SELECT prosrc FROM pg_proc WHERE oid='nas_cleanup_file_reserved(text,bigint)'::regprocedure`).Scan(&body); err != nil {
		t.Fatal(err)
	}
	body = strings.ReplaceAll(body, "reserved_kind", "$1")
	body = strings.ReplaceAll(body, "reserved_source", "$2")
	if _, err := conn.Exec(ctx, "SET plan_cache_mode = force_generic_plan"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "PREPARE f(text,bigint) AS "+body); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err := conn.QueryRow(ctx, "EXPLAIN (FORMAT JSON) EXECUTE f('raw', 1)").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(liveHoldPlanJSON(t, raw), func(p liveHoldNode) bool {
		return p.Index == "nas_cleanup_manifest_keys_idx"
	}) {
		t.Fatalf("the generic plan of nas_cleanup_file_reserved does not use nas_cleanup_manifest_keys_idx: %s", raw)
	}
}

func liveHoldRows(t *testing.T, ctx context.Context, conn *pgx.Conn, set string) []string {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT k FROM (`+set+`) q(s,k) ORDER BY k COLLATE "C"`)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

// liveHold runs the wire's live hold query for keys with no skips: the first hold found, or "" when none.
func liveHold(t *testing.T, ctx context.Context, conn *pgx.Conn, keys []string) (string, string) {
	t.Helper()
	sets, setKeys := liveHoldSkip(keys, keV3Skip{})
	var s, k string
	err := conn.QueryRow(ctx, liveHoldQuery, keys, sets, setKeys).Scan(&s, &k)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal(err)
	}
	return s, k
}

type liveHoldNode struct{ Type, Relation, Index, Function, IndexCond, RecheckCond string }

// liveHoldPlan is every node of query's plan for keys, with the wire's own skip pairs when query takes them.
func liveHoldPlan(t *testing.T, ctx context.Context, conn *pgx.Conn, query string, keys []string) []liveHoldNode {
	t.Helper()
	args := []any{keys}
	if strings.Contains(query, "$2") {
		sets, setKeys := liveHoldSkip(keys, keV3Skip{})
		args = append(args, sets, setKeys)
	}
	var raw []byte
	if err := conn.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+query, args...).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	return liveHoldPlanJSON(t, raw)
}

// liveHoldPlanJSON walks one EXPLAIN (FORMAT JSON) document's every node.
func liveHoldPlanJSON(t *testing.T, raw []byte) []liveHoldNode {
	t.Helper()
	type node struct {
		Type        string `json:"Node Type"`
		Relation    string `json:"Relation Name"`
		Index       string `json:"Index Name"`
		Function    string `json:"Function Name"`
		IndexCond   string `json:"Index Cond"`
		RecheckCond string `json:"Recheck Cond"`
		Plans       []node `json:"Plans"`
	}
	var top []struct{ Plan node }
	if err := json.Unmarshal(raw, &top); err != nil || len(top) != 1 {
		t.Fatal("unreadable plan", err)
	}
	var out []liveHoldNode
	var walk func(node)
	walk = func(n node) {
		out = append(out, liveHoldNode{n.Type, n.Relation, n.Index, n.Function, n.IndexCond, n.RecheckCond})
		for _, c := range n.Plans {
			walk(c)
		}
	}
	walk(top[0].Plan)
	return out
}

// liveHoldScans names what the plan builds whole: a file or cleanup table read end to end, an index read with no
// condition (a full Index Scan, an Index Only Scan or the Bitmap Index Scan under a Bitmap Heap Scan, which a
// conditioned-only Seq Scan rule would let through), or plan manifests decoded (the held-first form's
// reserved-files build).
func liveHoldScans(plan []liveHoldNode) []string {
	var bad []string
	for _, p := range plan {
		switch {
		case p.Type == "Seq Scan" && slices.Contains([]string{"recording_clips", "recording_collation_outputs",
			"nas_cleanup_source_holds", "nas_cleanup_items", "nas_cleanup_plans"}, p.Relation):
			bad = append(bad, p.Relation)
		case (p.Type == "Index Scan" || p.Type == "Index Only Scan" || p.Type == "Bitmap Index Scan") && p.IndexCond == "":
			bad = append(bad, p.Index+" whole")
		case p.Type == "Function Scan" && strings.HasPrefix(p.Function, "jsonb_array_elements"):
			bad = append(bad, "manifests")
		}
	}
	return bad
}
