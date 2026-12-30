package main

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// KE V3 phase 2b v3.8 (0337, phase2b-design-v3.8-delta.md v3.8.2 §Build additions 3) on real PostgreSQL: the waiver
// row shape and rulings, each new class positive and negative, nas_terminal's retry variant, and H1, H2 and H3.

const keV3RulingV38 = "b4b33a0a"

// output catalogues a collated output at key made from clips (keys) on recording rec, Oct day d, and returns its id.
func (p *keV3P2) output(key string, hour, rec int64, d string, clips ...string) int64 {
	p.t.Helper()
	p.exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1::bigint,'kev3v38__recording-'||$2::bigint||'__date-'||$3::date||'__hour-10__generation-'||$1::bigint,'kev3v38',$1::bigint,$2::bigint,$3::date,10,'collated',
 'joined/kev3v38/'||$1::bigint||'.json',repeat('a',64),'{}',1,1,0,0,0)`, hour, rec, d)
	p.exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,
 source_clip_ids,r2_verified_at) SELECT $1::bigint,1,1,$2,'S'||$1::bigint||'/out.mp4',10,repeat('c',64),($3::text||'T14:00:00Z')::timestamptz,
 ($3::text||'T14:01:00Z')::timestamptz,ARRAY(SELECT id FROM recording_clips WHERE object_key=ANY($4) ORDER BY id),now()`, hour, key, d, clips)
	return p.id(`SELECT id FROM recording_collation_outputs WHERE collation_hour_id=$1`, hour)
}

// clipID is the catalogue id of a clip key.
func (p *keV3P2) clipID(key string) int64 {
	return p.id(`SELECT id FROM recording_clips WHERE object_key=$1`, key)
}

func (p *keV3P2) count(q string, args ...any) int64 { return p.id(q, args...) }

// TestKEV3Phase2bV38ShapePostgres: one CHECK over (class, reason, source, attempt, kind), and each row's ruling per class.
func TestKEV3Phase2bV38ShapePostgres(t *testing.T) {
	p := newKEV3P2(t)
	for _, c := range []struct {
		args string
		want bool
	}{
		{"'nas_terminal','day_unit',5,1,'exact_partition'", true},
		{"'nas_terminal','day_unit',5,2,'exact_partition'", false},
		{"'nas_terminal','day_unit',5,3,'retired_receipt_chain'", true},
		{"'nas_terminal','day_unit',5,0,'retired_receipt_chain'", false},
		{"'nas_terminal','day_unit',0,1,'legacy_names_terminal'", false},
		{"'nas_terminal','day_unit',5,NULL,'exact_partition'", false},
		{"'retired_plan_ref','plan_manifest',0,0,'retired_plan_set'", true},
		{"'retired_plan_ref','cleanup_item',0,0,'retired_plan_set'", true},
		{"'retired_plan_ref','plan_manifest',0,NULL,NULL", false},
		{"'retired_plan_ref','clip_source_hold',0,0,'retired_plan_set'", true},
		{"'ke_cover_transfer','ke_survivor',0,0,'cover_transfer'", true},
		{"'ke_cover_transfer','ke_receipt',0,0,'cover_transfer'", true},
		{"'ke_cover_transfer','ke_receipt',7,0,'cover_transfer'", false},
		{"'no_catalog_identity','no_identity',0,0,'zero_catalog_rows'", true},
		{"'no_catalog_identity','no_window_row',0,0,'zero_catalog_rows'", false},
		{"'multi_stream_identity','identity_changed',0,0,'sealed_identity_set'", true},
		{"'multi_stream_identity','no_identity',0,0,'sealed_identity_set'", false},
		{"'multi_stream_identity','identity_changed',0,0,'zero_catalog_rows'", false},
		{"'not_live_served','page_link',0,NULL,NULL", true},
		{"'not_live_served','page_link',0,0,'cover_transfer'", false},
		{"'twin_ke_receipt','ke_receipt',9,NULL,NULL", true},
	} {
		var got bool
		okKEV3(t, c.args, p.conn.QueryRow(p.ctx, `SELECT ke_v3_waiver_shape(`+c.args+`)`).Scan(&got))
		if got != c.want {
			t.Errorf("shape(%s) = %v, want %v", c.args, got, c.want)
		}
	}
	// pg_restore checks the constraint with an empty search_path.
	var restorable bool
	var searchPath, shape string
	okKEV3(t, "schema", p.conn.QueryRow(p.ctx, `SELECT current_setting('search_path'),quote_ident(current_schema())||'.ke_v3_waiver_shape'`).Scan(&searchPath, &shape))
	okKEV3(t, "restore path", p.conn.QueryRow(p.ctx, `SELECT set_config('search_path','',false)`).Scan(new(string)))
	okKEV3(t, "shape on restore path", p.conn.QueryRow(p.ctx, `SELECT `+shape+`('nas_terminal','day_unit',5,1,'exact_partition')`).Scan(&restorable))
	okKEV3(t, "search path", p.conn.QueryRow(p.ctx, `SELECT set_config('search_path',$1,false)`, searchPath).Scan(new(string)))
	if !restorable {
		t.Error("a valid waiver fails its shape check on the restore path")
	}
	for _, c := range []struct{ class, kind, want string }{
		{"nas_terminal", "exact_partition", "55a639a0"}, {"nas_terminal", "retired_receipt_chain", keV3RulingV38},
		{"v3_transfer", "", "88e288c9"}, {"retired_plan_ref", "retired_plan_set", keV3RulingV38},
		{"ke_cover_transfer", "cover_transfer", keV3RulingV38}, {"no_catalog_identity", "zero_catalog_rows", keV3RulingV38},
		{"multi_stream_identity", "sealed_identity_set", keV3RulingV38},
	} {
		var got string
		okKEV3(t, c.class, p.conn.QueryRow(p.ctx, `SELECT left(ke_v3_class_ruling($1::ke_v3_waiver_class, nullif($2,'')::ke_v3_evidence_kind), 8)`,
			c.class, c.kind).Scan(&got))
		if got != c.want {
			t.Errorf("ruling(%s, %s) = %s, want %s", c.class, c.kind, got, c.want)
		}
	}
}

// TestKEV3Phase2bV38RetiredPlanRefPostgres: every plan naming the key (manifest, item, or source hold on its clip) must
// be retired, complete and resolved, re-judged live.
func TestKEV3Phase2bV38RetiredPlanRefPostgres(t *testing.T) {
	p := newKEV3P2(t)
	keV3FreezePin(p.exec) // a receipt with waivers seals only under the freeze
	planID := int64(100)
	plan := func(key, mode, state string) int64 {
		t.Helper()
		planID++
		p.exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode,approval_reason,approved_until)
 VALUES ($1::bigint,47,13,'kev3-plan-'||$1::bigint,repeat('a',64),jsonb_build_array(jsonb_build_object('object_key',$2::text,'kind','raw','source_id',1)),
 repeat('b',64),$3,'kev3 test',now()+interval '1 day')`, planID, key, mode)
		p.exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,state,item) VALUES ($1,1,$2,jsonb_build_object('object_key',$3::text))`,
			planID, state, key)
		return planID
	}
	m := p.clip("managed/r/plan.mp4", 6)
	plan(m.key, "retired", "keep")
	wantKEV3Err(t, "no class", p.record([]keV3Member{m}), "may not enter V3 custody: cleanup_item")
	okKEV3(t, "class", p.record([]keV3Member{m}, keV3RetiredPlanRef))
	if got, want := p.waivers(m.key), "retired_plan_ref cleanup_item 0 "+keV3RulingV38+",retired_plan_ref plan_manifest 0 "+keV3RulingV38; got != want || p.refusal(m.key) != "" {
		t.Fatalf("waivers %q, want %q; refusal %q", got, want, p.refusal(m.key))
	}
	// Re-judged over all current plans: a new open plan naming the key lapses the waiver.
	plan(m.key, "dry_run", "pending")
	if why := p.refusal(m.key); why != "cleanup_item" {
		t.Fatalf("new open plan: refusal %q", why)
	}

	open := p.clip("managed/r/open.mp4", 7)
	plan(open.key, "retired", "keep")
	plan(open.key, "enabled", "pending")
	wantKEV3Err(t, "one open plan", p.record([]keV3Member{open}, keV3RetiredPlanRef), "may not enter V3 custody: cleanup_item")

	unverified := p.clip("managed/r/unverified.mp4", 8)
	plan(unverified.key, "retired", "unverified")
	wantKEV3Err(t, "unverified item", p.record([]keV3Member{unverified}, keV3RetiredPlanRef), "may not enter V3 custody: cleanup_item")

	// An incomplete plan (manifest entries without items) and an item showing deletion authority without its receipt.
	incomplete := p.clip("managed/r/incomplete.mp4", 9)
	id := plan(incomplete.key, "retired", "keep")
	p.exec(`UPDATE nas_cleanup_plans SET manifest = manifest || manifest WHERE id=$1`, id)
	wantKEV3Err(t, "incomplete plan", p.record([]keV3Member{incomplete}, keV3RetiredPlanRef), "may not enter V3 custody: cleanup_item")
	issued := p.clip("managed/r/issued.mp4", 10)
	id = plan(issued.key, "retired", "keep")
	p.exec(`UPDATE nas_cleanup_items SET delete_ever_issued=true WHERE plan_id=$1`, id)
	wantKEV3Err(t, "unresolved item", p.record([]keV3Member{issued}, keV3RetiredPlanRef), "may not enter V3 custody: cleanup_item")

	// A plan holding the key's raw clip through a source hold joins the set (NAS owner v3.8.1); an empty set never waives.
	held := p.clip("managed/r/held.mp4", 11)
	plan(held.key, "retired", "keep")
	planID++
	p.exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode,approval_reason,approved_until)
 VALUES ($1,47,13,'kev3-hold',repeat('a',64),'[]',repeat('b',64),'enabled','kev3 test',now()+interval '1 day')`, planID)
	p.exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) VALUES ($1,$2)`, planID, p.clipID(held.key))
	var ok bool
	okKEV3(t, "hold set", p.conn.QueryRow(p.ctx, `SELECT ok FROM ke_v3_retired_plan_set($1)`, held.key).Scan(&ok))
	if ok {
		t.Fatal("an open plan holding the key's raw clip did not refuse the plan set")
	}
	okKEV3(t, "empty set", p.conn.QueryRow(p.ctx, `SELECT ok FROM ke_v3_retired_plan_set('managed/r/none.mp4')`).Scan(&ok))
	if ok {
		t.Fatal("an empty plan set waived")
	}
	// 0343: a clip held solely by a retired, complete, resolved plan's nas_cleanup_source_holds waives clip_source_hold;
	// an enabled plan holding the clip still refuses.
	srcHeld := p.clip("managed/r/srcheld.mp4", 12)
	rpID := plan("managed/r/other-in-plan.mp4", "retired", "keep")
	p.exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) VALUES ($1,$2)`, rpID, p.clipID(srcHeld.key))
	wantKEV3Err(t, "source hold no class", p.record([]keV3Member{srcHeld}), "may not enter V3 custody: clip_source_hold")
	okKEV3(t, "source hold retired plan", p.record([]keV3Member{srcHeld}, keV3RetiredPlanRef))
	wantKEV3Err(t, "source hold enabled plan", p.record([]keV3Member{held}, keV3RetiredPlanRef), "may not enter V3 custody: cleanup_item")
	// A retired plan that ever issued a delete (even a certified 'deleted' item) must still refuse the waiver.
	delHeld := p.clip("managed/r/delheld.mp4", 13)
	dpID := plan("managed/r/deleted-in-plan.mp4", "retired", "deleted")
	p.exec(`UPDATE nas_cleanup_items SET delete_ever_issued=true WHERE plan_id=$1`, dpID)
	p.exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) VALUES ($1,$2)`, dpID, p.clipID(delHeld.key))
	wantKEV3Err(t, "source hold issued-delete retired plan", p.record([]keV3Member{delHeld}, keV3RetiredPlanRef), "clip_source_hold")

	// 0344: batched ke_v3_retired_plan_sets(ks) matches scalar ke_v3_retired_plan_set(k) byte-for-byte across every case.
	batchKeys := []string{m.key, open.key, unverified.key, incomplete.key, issued.key, held.key, srcHeld.key, delHeld.key, "managed/r/none.mp4"}
	var mismatches, total int64
	okKEV3(t, "batch equivalence", p.conn.QueryRow(p.ctx, `
		WITH b AS (SELECT k, ok, sha FROM ke_v3_retired_plan_sets($1::text[]))
		SELECT count(*), count(*) FILTER (WHERE b.ok IS DISTINCT FROM s.ok OR b.sha IS DISTINCT FROM s.sha)
		FROM b CROSS JOIN LATERAL ke_v3_retired_plan_set(b.k) s`, batchKeys).Scan(&total, &mismatches))
	if total != int64(len(batchKeys)) || mismatches != 0 {
		t.Fatalf("ke_v3_retired_plan_sets: total=%d want=%d mismatches=%d", total, len(batchKeys), mismatches)
	}
	if n := p.count(`SELECT count(*) FROM ke_v3_retired_plan_sets(ARRAY[]::text[])`); n != 0 {
		t.Fatalf("empty batch returned %d rows, want 0", n)
	}
	var nullMatch bool
	okKEV3(t, "null element equivalence", p.conn.QueryRow(p.ctx, `
		SELECT count(*) = 1 AND bool_and(b.k IS NULL AND b.ok IS NOT DISTINCT FROM s.ok AND b.sha IS NOT DISTINCT FROM s.sha)
		FROM ke_v3_retired_plan_sets(ARRAY[NULL]::text[]) b
		CROSS JOIN LATERAL ke_v3_retired_plan_set(NULL::text) s`).Scan(&nullMatch))
	if !nullMatch {
		t.Fatal("ke_v3_retired_plan_sets(ARRAY[NULL]) diverged from ke_v3_retired_plan_set(NULL)")
	}
}

// keV3Cover seeds key's collated output (from clip src), a survivor row in a new load, and an exact present stitched
// receipt, and returns the output id.
func (p *keV3P2) cover(key, src string, hour int64, d string) int64 {
	p.t.Helper()
	out := p.output(key, hour, 70, d, src)
	load := p.id(`INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers) VALUES (repeat('5',64),1,1,1) RETURNING id`)
	p.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 VALUES ($1,$2,$3,10,repeat('c',64),repeat('a',32),$4,'ke-cover')`, load, out, key, p.clipID(src))
	p.exec(`INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,
 verdict,evidence_kind) VALUES ('admission',$1,$2,$3,10,repeat('a',32),200,10,'"'||repeat('a',32)||'"','present','stitched')`,
		out, key, p.clipID(src))
	return out
}

// TestKEV3Phase2bV38CoverTransferPostgres: type 10, the NAS cover's custody moves to V3 for every survivor row (any
// load) and stitched receipt of the key, or not at all; H2's fences after it.
func TestKEV3Phase2bV38CoverTransferPostgres(t *testing.T) {
	p := newKEV3P2(t)
	// nas_cleanup_ke_survivor_covers reads the window's effective instants, which the test window table derives here.
	p.exec(`ALTER TABLE nas_media_keep20_effective_windows ADD COLUMN start_at_effective timestamptz, ADD COLUMN end_at_effective timestamptz`)
	p.exec(`UPDATE nas_media_keep20_effective_windows SET start_at_effective=(first_keep_day-3)::timestamp AT TIME ZONE timezone,
 end_at_effective=(last_keep_day+1)::timestamp AT TIME ZONE timezone`)
	keV3FreezePin(p.exec) // a receipt with waivers seals only under the freeze
	src := p.clip("managed/c/src.mp4", 6)
	key := "joined/c/objects/" + strings.Repeat("c1", 32) + ".mp4"
	p.cover(key, src.key, 601, "2026-10-06")
	m := keV3Member{key, 10, src.etag, 7, "2026-10-06", "2026-10-06"}
	var covered int64
	okKEV3(t, "cover", p.conn.QueryRow(p.ctx, `SELECT count(*) FROM nas_cleanup_ke_survivor_covers(ARRAY[$1::bigint])`, p.clipID(src.key)).Scan(&covered))
	if covered != 1 {
		t.Fatalf("before the transfer the clip has %d covers", covered)
	}
	wantKEV3Err(t, "no class", p.record([]keV3Member{m}), "may not enter V3 custody: ke_survivor")
	plan := p.transferPlan(m, keV3KECoverTransfer)
	okKEV3(t, "class", p.record([]keV3Member{m}, keV3KECoverTransfer))
	// One key, two predecessors: the sealed plan names each survivor row and stitched receipt, and is what committed.
	if strings.Count(plan, "\n") != 2 || !strings.Contains(plan, key+"\tke_cover_transfer\tsurvivor\t") ||
		!strings.Contains(plan, key+"\tke_cover_transfer\treceipt\t") || p.committedTransfers(key) != plan {
		t.Fatalf("plan %q, committed %q", plan, p.committedTransfers(key))
	}
	if got, want := p.waivers(key), "ke_cover_transfer ke_receipt 0 "+keV3RulingV38+",ke_cover_transfer ke_survivor 0 "+keV3RulingV38; got != want || p.refusal(key) != "" {
		t.Fatalf("waivers %q, want %q; refusal %q", got, want, p.refusal(key))
	}
	if n := p.count(`SELECT count(*) FROM ke_v3_cover_transfers t JOIN ke_v3_custody c ON c.id=t.custody_id WHERE c.object_key=$1`, key); n != 2 {
		t.Fatalf("%d cover transfers, want 2", n)
	}
	t.Run("H2", func(t *testing.T) {
		// The whole clip is uncovered (never just the row), and no later load, survivor row or positive stitched
		// receipt can reopen it. Loads themselves stay open (narrowed fence): a later load covering the same clip
		// through another output still leaves the clip uncovered.
		p.exec("ALTER TABLE nas_cleanup_ke_receipts ENABLE ALWAYS TRIGGER ke_v3_cover_fence")
		okKEV3(t, "cover", p.conn.QueryRow(p.ctx, `SELECT count(*) FROM nas_cleanup_ke_survivor_covers(ARRAY[$1::bigint])`, p.clipID(src.key)).Scan(&covered))
		if covered != 0 {
			t.Fatalf("after the transfer the clip has %d covers", covered)
		}
		other := "joined/c/objects/" + strings.Repeat("c9", 32) + ".mp4"
		otherOut := p.output(other, 609, 70, "2026-10-06", src.key)
		later := p.id(`INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers) VALUES (repeat('6',64),1,1,1) RETURNING id`)
		p.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 VALUES ($1,$2,$3,10,repeat('c',64),repeat('a',32),$4,'ke-cover')`, later, otherOut, other, p.clipID(src.key))
		okKEV3(t, "cover after a later load", p.conn.QueryRow(p.ctx, `SELECT count(*) FROM nas_cleanup_ke_survivor_covers(ARRAY[$1::bigint])`, p.clipID(src.key)).Scan(&covered))
		if covered != 0 {
			t.Fatalf("a later load reopened the transferred clip: %d covers", covered)
		}
		if got, want := p.waivers(key), "ke_cover_transfer ke_receipt 0 "+keV3RulingV38+",ke_cover_transfer ke_survivor 0 "+keV3RulingV38; got != want || p.refusal(key) != "" {
			t.Fatalf("after a later load: waivers %q, want %q; refusal %q", got, want, p.refusal(key))
		}
		_, err := p.conn.Exec(p.ctx, `INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 SELECT max(load_id),max(output_id),$1,10,repeat('c',64),repeat('a',32),max(clip_id)+1,'ke-cover' FROM nas_cleanup_ke_survivors`, key)
		wantKEV3Err(t, "new survivor", err, "left R2 for V3 custody")
		_, err = p.conn.Exec(p.ctx, `INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,
 head_size,head_etag,verdict,evidence_kind) VALUES ('enable',1,$1,$2,10,repeat('a',32),200,10,repeat('a',32),'present','stitched')`, key, p.clipID(src.key))
		wantKEV3Err(t, "new stitched receipt", err, "left R2 for V3 custody")
		_, err = p.conn.Exec(p.ctx, `DELETE FROM ke_v3_cover_transfers`)
		wantKEV3Err(t, "append-only", err, "append-only")
	})
	t.Run("duplicate and orphan", func(t *testing.T) {
		plain := p.clip("managed/c/plain.mp4", 7)
		okKEV3(t, "plain", p.record([]keV3Member{plain}))
		err := pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
			_, err := tx.Exec(p.ctx, `INSERT INTO ke_v3_cover_transfers(receipt_id,custody_id) SELECT x.id,c.id FROM nas_cleanup_ke_receipts x,
 ke_v3_custody c WHERE x.object_key=$1 AND c.object_key=$2`, key, plain.key)
			return err
		})
		wantKEV3Err(t, "duplicate", err, "duplicate key")
		other := p.clip("managed/c/other-src.mp4", 8)
		okey := "joined/c/objects/" + strings.Repeat("c2", 32) + ".mp4"
		p.exec(`INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,
 verdict,evidence_kind) VALUES ('admission',$1,$2,$3,10,repeat('a',32),200,10,repeat('a',32),'present','stitched')`,
			p.output(okey, 602, 70, "2026-10-08", other.key), okey, p.clipID(other.key))
		err = pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
			_, err := tx.Exec(p.ctx, `INSERT INTO ke_v3_cover_transfers(receipt_id,custody_id) SELECT x.id,c.id FROM nas_cleanup_ke_receipts x,
 ke_v3_custody c WHERE x.object_key=$1 AND c.object_key=$2`, okey, plain.key)
			return err
		})
		wantKEV3Err(t, "orphan", err, "is not the exact same-statement transfer of every cover")
	})
	t.Run("blank survivor etag", func(t *testing.T) {
		// 0342: legacy nas_cleanup_ke_survivors rows loaded with etag='' qualify when size and lineage match;
		// wrong size or non-empty wrong ETag still fail closed.
		src2 := p.clip("managed/c/src2.mp4", 7)
		blankKey := "joined/c/objects/" + strings.Repeat("b1", 32) + ".mp4"
		outID := p.output(blankKey, 650, 70, "2026-10-06", src2.key)
		loadID := p.id(`INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers) VALUES (repeat('7',64),1,1,1) RETURNING id`)
		p.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 VALUES ($1,$2,$3,10,repeat('c',64),'',$4,'ke-cover')`, loadID, outID, blankKey, p.clipID(src2.key))
		wantKEV3Err(t, "wrong size", p.record([]keV3Member{{blankKey, 99, src2.etag, 7, "2026-10-06", "2026-10-06"}}, keV3KECoverTransfer), "ke_survivor")
		okKEV3(t, "blank etag matching size", p.record([]keV3Member{{blankKey, 10, src2.etag, 7, "2026-10-06", "2026-10-06"}}, keV3KECoverTransfer))
		badKey := "joined/c/objects/" + strings.Repeat("b2", 32) + ".mp4"
		outID2 := p.output(badKey, 651, 70, "2026-10-06", src2.key)
		p.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 VALUES ($1,$2,$3,10,repeat('c',64),repeat('f',32),$4,'ke-cover')`, loadID, outID2, badKey, p.clipID(src2.key))
		wantKEV3Err(t, "non-empty wrong etag", p.record([]keV3Member{{badKey, 10, src2.etag, 7, "2026-10-06", "2026-10-06"}}, keV3KECoverTransfer), "ke_survivor")
	})
	t.Run("refusals", func(t *testing.T) {
		member := func(k string) keV3Member {
			return keV3Member{k, 10, strings.Repeat("a", 32), 7, "2026-10-09", "2026-10-09"}
		}
		seed := func(name string, hour int64) (keV3Member, int64) {
			s := p.clip("managed/c/"+name+"-src.mp4", 9)
			k := "joined/c/objects/" + sha256Hex([]byte(name)) + ".mp4"
			return member(k), p.cover(k, s.key, hour, "2026-10-09")
		}
		// Partial: a second survivor row (another load) the statement does not transfer.
		partial, out := seed("p", 611)
		load := p.id(`INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers) VALUES (repeat('7',64),1,1,1) RETURNING id`)
		p.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 SELECT $1,output_id,object_key,size_bytes,sha256,etag,clip_id,source FROM nas_cleanup_ke_survivors WHERE output_id=$2`, load, out)
		const scan = "FROM nas_cleanup_ke_survivors s WHERE s.object_key = c.object_key"
		if strings.Count(keV3RecordSQL, scan) != 1 {
			t.Fatal("tamper target moved")
		}
		rec := keV3Rec([]keV3Member{partial}, func(r *keV3Receipt) { r.Classes = keV3Classes{keV3KECoverTransfer} })
		err := pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
			_, err := tx.Exec(p.ctx, strings.Replace(keV3RecordSQL, scan, scan+" AND s.load_id <> "+itoa(load), 1),
				keV3RecordArgs(rec, 1, 10, keV3MembersSHA(rec.Members))...)
			return err
		})
		wantKEV3Err(t, "partial", err, "may not enter V3 custody: ke_survivor")
		okKEV3(t, "whole", p.record([]keV3Member{partial}, keV3KECoverTransfer))

		// Wrong size or ETag: the survivor row is not custody's object.
		etag, _ := seed("e", 612)
		etag.etag = strings.Repeat("b", 32)
		wantKEV3Err(t, "wrong etag", p.record([]keV3Member{etag}, keV3KECoverTransfer), "may not enter V3 custody: ke_survivor")
		size, _ := seed("s", 613)
		size.size = 11
		wantKEV3Err(t, "wrong size", p.record([]keV3Member{size}, keV3KECoverTransfer), "may not enter V3 custody: ke_survivor")
		// A failed or blank-ETag receipt holds; it is never waived.
		failed, _ := seed("f", 614)
		p.exec(`INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,
 verdict,evidence_kind) SELECT 'admission',output_id,object_key,clip_id,10,'',404,0,'','missing','stitched' FROM nas_cleanup_ke_receipts WHERE object_key=$1`, failed.key)
		wantKEV3Err(t, "failed receipt", p.record([]keV3Member{failed}, keV3KECoverTransfer), "may not enter V3 custody: ke_survivor")
		// Wrong clip: a survivor row whose clip is not in the output's sources.
		clip, _ := seed("w", 615)
		stranger := p.clip("managed/c/stranger.mp4", 10)
		p.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 SELECT load_id,output_id,object_key,size_bytes,sha256,etag,$2,source FROM nas_cleanup_ke_survivors WHERE object_key=$1`, clip.key, p.clipID(stranger.key))
		wantKEV3Err(t, "wrong clip", p.record([]keV3Member{clip}, keV3KECoverTransfer), "may not enter V3 custody: ke_survivor")
		// H5 and the NAS owner: a pending day unit of a non-retired plan on a covered clip's directory vetoes.
		active, _ := seed("a", 616)
		p.exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,mode)
 VALUES (2,47,13,'kev3-day-open','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',$1,1,1,10,'paused')`, strings.Repeat("e", 64))
		p.exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state)
 VALUES (2,1,7,'S7/October/09','2026-10-09',1,10,'pending')`)
		wantKEV3Err(t, "active source day", p.record([]keV3Member{active}, keV3KECoverTransfer), "may not enter V3 custody: ke_survivor")
	})
	t.Run("failed HEAD after the transfer", func(t *testing.T) {
		// Review K7/H9: the fence admits a negative stitched receipt after the transfer. It fails the cover set and has
		// no transfer row, so the ke_cover_transfer waiver lapses and the key holds; it is never transferred.
		if why := p.refusal(key); why != "" {
			t.Fatalf("before the failed HEAD: refusal %q", why)
		}
		p.exec(`INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,
 verdict,evidence_kind) SELECT 'enable',output_id,object_key,clip_id,10,repeat('a',32),404,0,'','missing','stitched'
 FROM nas_cleanup_ke_receipts WHERE object_key=$1 AND verdict='present'`, key)
		if why := p.refusal(key); why == "" {
			t.Fatal("a failed stitched HEAD after the transfer did not hold the key")
		}
		if n := p.count(`SELECT count(*) FROM ke_v3_cover_transfers t JOIN ke_v3_custody c ON c.id=t.custody_id WHERE c.object_key=$1`, key); n != 2 {
			t.Fatalf("%d cover transfers after the failed HEAD, want the original 2", n)
		}
	})
}

// TestKEV3Phase2bV38NoCatalogIdentityPostgres: zero rows in all three catalog tables, no path hold, an explicit typed
// waiver for a NULL-identity custody row (H3), re-checked live.
func TestKEV3Phase2bV38NoCatalogIdentityPostgres(t *testing.T) {
	p := newKEV3P2(t)
	none := func(k string) keV3Member { return keV3Member{k, 10, strings.Repeat("a", 32), 0, "", ""} }
	ghost := none("joined/g/objects/" + strings.Repeat("ab", 32) + ".mp4")
	wantKEV3Err(t, "no class", p.record([]keV3Member{ghost}), "may not enter V3 custody: no_identity")
	// H3: every pre-existing class refuses a NULL-identity custody row without the typed waiver.
	for _, c := range []keV3Class{keV3NASTerminal, keV3NotLiveServed, keV3OwnerKeepPrefix, keV3Transfer, keV3TwinKEReceipt,
		keV3RetiredPlanRef, keV3KECoverTransfer, keV3MultiStreamIdentity} {
		wantKEV3Err(t, "H3 "+c.String(), p.record([]keV3Member{ghost}, c), "may not enter V3 custody: no_identity")
	}
	keV3FreezePin(p.exec)
	wantKEV3Err(t, "H3 all others", p.record([]keV3Member{ghost}, keV3NASTerminal, keV3NotLiveServed, keV3OwnerKeepPrefix, keV3Transfer,
		keV3TwinKEReceipt, keV3RetiredPlanRef, keV3KECoverTransfer, keV3MultiStreamIdentity), "may not enter V3 custody: no_identity")
	okKEV3(t, "class", p.record([]keV3Member{ghost}, keV3NoCatalogIdentity))
	if got, want := p.waivers(ghost.key), "no_catalog_identity identity_changed 0 "+keV3RulingV38+",no_catalog_identity no_identity 0 "+keV3RulingV38; got != want || p.refusal(ghost.key) != "" {
		t.Fatalf("waivers %q, want %q; refusal %q", got, want, p.refusal(ghost.key))
	}
	if n := p.count(`SELECT count(*) FROM ke_v3_custody WHERE object_key=$1 AND stream_id IS NULL AND first_day IS NULL AND last_day IS NULL`, ghost.key); n != 1 {
		t.Fatal("custody identity is not NULL")
	}
	var check bool
	okKEV3(t, "check", p.conn.QueryRow(p.ctx, `SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conname='ke_v3_custody_identity_all_or_none')`).Scan(&check))
	if !check {
		t.Fatal("no all-or-none identity CHECK")
	}
	// A catalog row appearing later (any table, any bucket) lapses the waiver at the wire.
	src := p.clip("managed/g/src.mp4", 6)
	p.output(ghost.key, 701, 70, "2026-10-06", src.key)
	if why := p.refusal(ghost.key); why == "" {
		t.Fatal("a catalog row appeared and the key may still leave")
	}
	other := none("joined/g/objects/" + strings.Repeat("cd", 32) + ".mp4")
	p.exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,clip_start_at,clip_end_at,display_path)
 VALUES (70,1,'e','another-bucket',$1,10,now(),now(),now()+interval '1 minute','S7/other/x.mp4')`, other.key)
	wantKEV3Err(t, "row in another bucket", p.record([]keV3Member{other}, keV3NoCatalogIdentity), "may not enter V3 custody: no_identity")

	// The path's own stream and day: a managed plaza path inside a live keep-20 window holds; outside it leaves; an
	// unresolved folder or any other path form holds.
	p.exec(`UPDATE recordings SET folder_name='F7_Plaza' WHERE id=70`)
	live := none("managed/acct-1/F7_Plaza/November/15-Sunday/F7_Plaza_2026_November_W3_Sunday_hour_10.mp4")
	wantKEV3Err(t, "live window", p.record([]keV3Member{live}, keV3NoCatalogIdentity), "may not enter V3 custody: no_identity")
	past := none("managed/acct-1/F7_Plaza/October/15-Thursday/F7_Plaza_2026_October_W3_Thursday_hour_10.mp4")
	okKEV3(t, "outside the window", p.record([]keV3Member{past}, keV3NoCatalogIdentity))
	for _, k := range []string{"managed/acct-1/Nowhere/October/15-Thursday/Nowhere_2026_October_W3_Thursday_hour_10.mp4",
		"managed/acct-1/F7_Plaza/February/30-Monday/F7_Plaza_2026_February_W5_Monday_hour_10.mp4",
		"experimental/x/408/y.mp4", "raw/stream/78/z.mp4"} {
		wantKEV3Err(t, "path "+k, p.record([]keV3Member{none(k)}, keV3NoCatalogIdentity), "may not enter V3 custody")
	}
}

// TestKEV3Phase2bV38MultiStreamPostgres: every source tuple sealed and every sealed tuple's window checked live (H1);
// a catalog change after record refuses.
func TestKEV3Phase2bV38MultiStreamPostgres(t *testing.T) {
	p := newKEV3P2(t)
	keV3FreezePin(p.exec) // a receipt with waivers seals only under the freeze
	p.exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,stream_id,cron_expr) VALUES (100,1,1,'r100','u',10,'* * * * *')`)
	p.exec(`INSERT INTO nas_media_keep20_effective_windows VALUES (10,'America/New_York',true,'2026-11-10','2026-11-30')`)
	multi := func(name string, d int) keV3Member {
		m := p.clip("joined/m/objects/"+strings.Repeat(name, 64)+".mp4", d)
		p.output(m.key, int64(800+d), 100, m.from, m.key) // the same key catalogued again on stream 10
		return m
	}
	m := multi("a", 6)
	wantKEV3Err(t, "no class", p.record([]keV3Member{m}), "may not enter V3 custody: identity_changed")
	okKEV3(t, "class", p.record([]keV3Member{m}, keV3MultiStreamIdentity))
	if got, want := p.waivers(m.key), "multi_stream_identity identity_changed 0 "+keV3RulingV38; got != want || p.refusal(m.key) != "" {
		t.Fatalf("waivers %q, want %q; refusal %q", got, want, p.refusal(m.key))
	}
	if n := p.count(`SELECT count(*) FROM ke_v3_custody_identities i JOIN ke_v3_custody c ON c.id=i.custody_id WHERE c.object_key=$1`, m.key); n != 2 {
		t.Fatalf("%d sealed tuples, want 2", n)
	}
	_, err := p.conn.Exec(p.ctx, `DELETE FROM ke_v3_custody_identities`)
	wantKEV3Err(t, "append-only", err, "append-only")
	// H1: stream 10's window moves to cover the key after record: the wire refuses.
	p.exec(`UPDATE nas_media_keep20_effective_windows SET first_keep_day='2026-10-01' WHERE stream_id=10`)
	if why := p.refusal(m.key); why != "identity_changed" {
		t.Fatalf("H1: refusal %q", why)
	}
	// Overlapping at record refuses; an unknown window (no row) holds.
	o := multi("b", 7)
	wantKEV3Err(t, "overlap", p.record([]keV3Member{o}, keV3MultiStreamIdentity), "may not enter V3 custody")
	p.exec(`UPDATE nas_media_keep20_effective_windows SET first_keep_day='2026-11-10' WHERE stream_id=10`)
	if why := p.refusal(m.key); why != "" {
		t.Fatalf("window restored: refusal %q", why)
	}
	// The catalog set changes after record (a source's digest): refuses.
	p.exec(`UPDATE recording_collation_outputs SET sha256=repeat('d',64) WHERE object_key=$1`, m.key)
	if why := p.refusal(m.key); why != "identity_changed" {
		t.Fatalf("catalog changed: refusal %q", why)
	}
	// A single-stream key is never this class's.
	single := p.clip("managed/m/single.mp4", 8)
	single.from = "2026-10-07"
	wantKEV3Err(t, "single stream", p.record([]keV3Member{single}, keV3MultiStreamIdentity), "may not enter V3 custody: identity_changed")
}

// TestKEV3Phase2bV38RetryPostgres: nas_terminal's retry variant waives a retired, drained unit with several receipts and
// refuses a pending one; 0334's attempt-1 kinds are unchanged.
func TestKEV3Phase2bV38RetryPostgres(t *testing.T) {
	p := newKEV3P2(t)
	keV3FreezePin(p.exec) // a receipt with waivers seals only under the freeze
	receipt := func(n int, outcome string) string {
		media, refusal := "1", ""
		if outcome == "refused" {
			media, refusal = "0", "client refused"
		}
		return `{"attempt":` + itoa(int64(n)) + `,"outcome":"` + outcome + `","refusal":"` + refusal + `","client_version":"v1","media_files":` + media +
			`,"media_bytes":10,"sidecar_files":0,"sidecar_bytes":0,"remaining_files":1}`
	}
	unit := func(name string, ordinal, d int, state string, receipts ...string) {
		p.exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state,attempt,permit_token_sha256,receipts,names)
 VALUES (1,$1,7,'S7/October/'||lpad($2::int::text,2,'0'),('2026-10-'||lpad($2::int::text,2,'0'))::date,1,10,$3,$4,repeat('f',64),$5::jsonb,
 jsonb_build_array(jsonb_build_object('name',$6::text,'size_bytes',10)))`, ordinal, d, state, len(receipts),
			"["+strings.Join(receipts, ",")+"]", name)
	}
	m := p.clip("managed/t/retry.mp4", 21)
	unit("retry.mp4", 2, 21, "client_refused", receipt(1, "partial"), receipt(2, "refused"))
	wantKEV3Err(t, "no class", p.record([]keV3Member{m}), "may not enter V3 custody: day_unit")
	okKEV3(t, "retry", p.record([]keV3Member{m}, keV3NASTerminal))
	var attempt int
	var kind, ruling string
	okKEV3(t, "row", p.conn.QueryRow(p.ctx, `SELECT w.attempt, w.kind::text, left(w.ruling_sha256,8) FROM ke_v3_waivers w JOIN ke_v3_custody c
 ON c.id=w.custody_id WHERE c.object_key=$1`, m.key).Scan(&attempt, &kind, &ruling))
	if attempt != 2 || kind != "retired_receipt_chain" || ruling != keV3RulingV38 || p.refusal(m.key) != "" {
		t.Fatalf("retry waiver attempt %d kind %s ruling %s refusal %q", attempt, kind, ruling, p.refusal(m.key))
	}
	// A pending unit (0314's drained function accepts it) is refused by the class (H6).
	pending := p.clip("managed/t/pending.mp4", 22)
	unit("pending.mp4", 3, 22, "pending", receipt(1, "partial"))
	wantKEV3Err(t, "pending", p.record([]keV3Member{pending}, keV3NASTerminal), "may not enter V3 custody: day_unit")
	// An outstanding expiry is never drained.
	expiry := p.clip("managed/t/expiry.mp4", 23)
	unit("expiry.mp4", 4, 23, "client_refused", receipt(1, "partial"), receipt(2, "refused"))
	p.exec(`UPDATE nas_cleanup_day_units SET permit_expires_at=now() WHERE ordinal=4 AND plan_id=1`)
	wantKEV3Err(t, "expiry", p.record([]keV3Member{expiry}, keV3NASTerminal), "may not enter V3 custody: day_unit")
	// The retry variant still needs the key's basename and size among the unit's files.
	stranger := p.clip("managed/t/stranger.mp4", 24)
	unit("other.mp4", 5, 24, "client_refused", receipt(1, "partial"), receipt(2, "refused"))
	wantKEV3Err(t, "unnamed", p.record([]keV3Member{stranger}, keV3NASTerminal), "may not enter V3 custody: day_unit")
	// The waiver lapses live when its unit moves.
	p.exec(`UPDATE nas_cleanup_day_units SET refusal='moved' WHERE ordinal=2 AND plan_id=1`)
	if why := p.refusal(m.key); why != "day_unit" {
		t.Fatalf("moved unit: refusal %q", why)
	}
}
