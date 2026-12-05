package main

import (
	"fmt"
	"strings"
	"testing"
)

const keV3RulingNoLiveWindow = "be24213b"

// TestKEV3NoLiveWindowPostgres (Mooney, Dec 5): a key whose streams have no keep-20 window leaves on an exact V3
// receipt when none of them is in the frozen pin's Best-14 load; a stream in that load without a window row is an
// anomaly and holds. The class waives exactly the four window-row reasons, never owner_keep_stream, and lapses at the
// wire when the served load changes.
func TestKEV3NoLiveWindowPostgres(t *testing.T) {
	p := newKEV3P2(t)
	for _, c := range []struct {
		args string
		want bool
	}{
		{"'no_live_window','no_window_row',0,0,'no_live_window_streams'", true},
		{"'no_live_window','bad_interval',0,0,'no_live_window_streams'", true},
		{"'no_live_window','not_keep_everything',0,0,'no_live_window_streams'", true},
		{"'no_live_window','identity_changed',0,0,'no_live_window_streams'", true},
		{"'no_live_window','owner_keep_stream',0,0,'no_live_window_streams'", false},
		{"'no_live_window','live_keep20_window',0,0,'no_live_window_streams'", false},
		{"'no_live_window','no_identity',0,0,'no_live_window_streams'", false},
		{"'no_live_window','no_window_row',0,0,'zero_catalog_rows'", false},
	} {
		var got bool
		okKEV3(t, c.args, p.conn.QueryRow(p.ctx, `SELECT ke_v3_waiver_shape(`+c.args+`)`).Scan(&got))
		if got != c.want {
			t.Errorf("shape(%s) = %v, want %v", c.args, got, c.want)
		}
	}
	// Stream 9 (recording 90) has no keep-20 window row.
	noWindow := func(key string) keV3Member {
		p.exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (90,1,'e','stoarama',$1,10,'2026-10-06T14:00:00Z','2026-10-06T14:00:00Z',
 '2026-10-06T14:01:00Z','S9/October/06/x.mp4')`, key)
		return keV3Member{key, 10, strings.Repeat("a", 32), 0, "", ""}
	}
	load := func(streams ...int) {
		id := p.id(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('b',64),$1,$1,generation FROM gss_public_generation_pin WHERE singleton RETURNING id`, len(streams))
		for _, s := range streams {
			p.exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date) VALUES ($1,$2,$3,'2026-11-20')`, id, s, s*10)
		}
	}
	leave := noWindow("managed/k/nowindow.mp4")
	wantKEV3Err(t, "no class", p.record([]keV3Member{leave}), "may not enter V3 custody")
	keV3FreezePin(p.exec)
	wantKEV3Err(t, "no pinned load", p.record([]keV3Member{leave}, keV3NoLiveWindow), "may not enter V3 custody")
	load(7)
	okKEV3(t, "leaves", p.record([]keV3Member{leave}, keV3NoLiveWindow))
	want := "no_live_window bad_interval 0 " + keV3RulingNoLiveWindow + ",no_live_window identity_changed 0 " + keV3RulingNoLiveWindow +
		",no_live_window no_window_row 0 " + keV3RulingNoLiveWindow + ",no_live_window not_keep_everything 0 " + keV3RulingNoLiveWindow
	if got := p.waivers(leave.key); got != want || p.refusal(leave.key) != "" {
		t.Fatalf("waivers %q, want %q; refusal %q", got, want, p.refusal(leave.key))
	}
	// Unknown streams (review Codex, 291d84a3): recording 91 has no stream. A key whose only catalog row is on it, a
	// collated key on stream 9 whose source clip is on it, and one whose source clip does not exist all hold at record;
	// a recorded key whose recording loses its stream lapses at the wire.
	p.exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,stream_id,cron_expr)
 VALUES (91,1,1,'r91','u',NULL,'* * * * *'),(92,1,1,'r92','u',9,'* * * * *')`)
	onRecording := func(rec int, key string) keV3Member {
		p.exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES ($1,1,'e','stoarama',$2,10,'2026-10-06T14:00:00Z','2026-10-06T14:00:00Z',
 '2026-10-06T14:01:00Z','S9/October/06/x.mp4')`, rec, key)
		return keV3Member{key, 10, strings.Repeat("a", 32), 0, "", ""}
	}
	unknown := onRecording(91, "managed/k/unknown.mp4")
	wantKEV3Err(t, "all unknown", p.record([]keV3Member{unknown}, keV3NoLiveWindow), "may not enter V3 custody")
	p.exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(901,'nlw__recording-90__date-2026-10-06__hour-10__generation-2','nlw',2,90,'2026-10-06',10,'collated','joined/nlw/manifest.json',
 repeat('a',64),'{}',1,1,0,0,0)`)
	collated := func(key, sources string) keV3Member {
		p.exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,
 source_clip_ids,r2_verified_at) VALUES (901,(SELECT count(*)+1 FROM recording_collation_outputs WHERE collation_hour_id=901),9,$1,
 'S9/October/06/nlw/'||md5($1),10,repeat('c',64),'2026-10-06T14:00:00Z','2026-10-06T14:01:00Z',(`+sources+`),now())`, key)
		return keV3Member{key, 10, strings.Repeat("a", 32), 9, "2026-10-06", "2026-10-06"}
	}
	mixed := collated("joined/nlw/objects/"+strings.Repeat("a1", 32)+".mp4", `SELECT ARRAY[id] FROM recording_clips WHERE object_key='managed/k/unknown.mp4'`)
	wantKEV3Err(t, "mixed known and unknown", p.record([]keV3Member{mixed}, keV3NoLiveWindow), "may not enter V3 custody")
	ghost := collated("joined/nlw/objects/"+strings.Repeat("b2", 32)+".mp4", `SELECT ARRAY[987654]::bigint[]`)
	wantKEV3Err(t, "unresolved source clip", p.record([]keV3Member{ghost}, keV3NoLiveWindow), "may not enter V3 custody")
	known := collated("joined/nlw/objects/"+strings.Repeat("c3", 32)+".mp4", `SELECT ARRAY[id] FROM recording_clips WHERE object_key='managed/k/nowindow.mp4'`)
	okKEV3(t, "collated, every stream known", p.record([]keV3Member{known}, keV3NoLiveWindow))
	lapse := onRecording(92, "managed/k/lapse.mp4")
	okKEV3(t, "lapse leaves", p.record([]keV3Member{lapse}, keV3NoLiveWindow))
	p.exec(`UPDATE recordings SET stream_id = NULL WHERE id = 92`)
	if why := p.refusal(lapse.key); why == "" {
		t.Fatal("the key's recording lost its stream and the no-window key may still leave")
	}
	if why := p.refusal(known.key); why != "" {
		t.Fatalf("an unrelated recording lost its stream and the known key holds: %s", why)
	}
	// A managed path must resolve too (review Codex round 3): a key whose catalog stream 9 qualifies but whose path names
	// an account folder with no recording holds at record; a recorded key whose folder loses its last recording lapses
	// at the wire though its catalog stream is unchanged.
	const pathKey = "managed/acct-1/%s/October/06-Tuesday/t_2026_October_W1_Tuesday_hour_14.mp4"
	unmapped := onRecording(90, fmt.Sprintf(pathKey, "nlwunmapped"))
	wantKEV3Err(t, "unmapped managed path", p.record([]keV3Member{unmapped}, keV3NoLiveWindow), "may not enter V3 custody")
	p.exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,stream_id,cron_expr,folder_name)
 VALUES (93,1,1,'r93','u',9,'* * * * *','nlwmapped')`)
	mapped := onRecording(90, fmt.Sprintf(pathKey, "nlwmapped"))
	okKEV3(t, "mapped managed path", p.record([]keV3Member{mapped}, keV3NoLiveWindow))
	// A managed account the resolver can't parse (19 digits, a valid bigint past its 1–18) is still a managed path to
	// resolve (review Codex round 4): it holds at record and at the live predicate, though folder nlwmapped exists.
	for _, acct := range []string{"1000000000000000000", "x"} {
		wide := onRecording(90, "managed/acct-"+acct+"/nlwmapped/October/06-Tuesday/t_2026_October_W1_Tuesday_hour_14.mp4")
		wantKEV3Err(t, "account "+acct, p.record([]keV3Member{wide}, keV3NoLiveWindow), "may not enter V3 custody")
		var live *string
		okKEV3(t, "live "+acct, p.conn.QueryRow(p.ctx, `SELECT ke_v3_no_live_window($1, 9)`, wide.key).Scan(&live))
		if live != nil {
			t.Fatalf("account %s: the live predicate waives an unresolved managed path", acct)
		}
	}
	p.exec(`UPDATE recordings SET folder_name = 'nlwelsewhere' WHERE id = 93`)
	if why := p.refusal(mapped.key); why == "" {
		t.Fatal("the key's managed path lost its last recording and the no-window key may still leave")
	}
	// The anomaly: stream 9 is in the pinned generation's load but has no window row. A new key holds, and the
	// recorded key's waiver lapses at the wire because the served load it sealed changed.
	load(7, 9)
	anomaly := noWindow("managed/k/anomaly.mp4")
	wantKEV3Err(t, "anomaly", p.record([]keV3Member{anomaly}, keV3NoLiveWindow), "may not enter V3 custody")
	if why := p.refusal(leave.key); why == "" {
		t.Fatal("the served load changed and the no-window key may still leave")
	}
}

// TestKEV3NoLiveWindowBranchesPostgres (review Claude round 3): every stream source the predicate reads, one case each,
// so dropping any branch of ke_v3_no_live_window fails a case. Stream 7 has a window and is not in the load; stream 8
// has a window; stream 9 has none and is not in the load; recording 191 has no stream.
func TestKEV3NoLiveWindowBranchesPostgres(t *testing.T) {
	p := newKEV3P2(t)
	keV3FreezePin(p.exec)
	load := p.id(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('b',64),1,1,generation FROM gss_public_generation_pin WHERE singleton RETURNING id`)
	p.exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date) VALUES ($1,8,80,'2026-11-20')`, load)
	p.exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,stream_id,cron_expr,folder_name) VALUES
 (191,1,1,'r191','u',NULL,'* * * * *','nullfolder'),(171,1,1,'r171','u',7,'* * * * *','winfolder'),
 (199,1,1,'r199','u',9,'* * * * *','ninefolder')`)
	clip := func(rec int, key string) int64 {
		p.exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES ($1,1,'e','stoarama',$2,10,'2026-10-06T14:00:00Z','2026-10-06T14:00:00Z',
 '2026-10-06T14:01:00Z','S/October/06/'||md5($2))`, rec, key)
		return p.id(`SELECT id FROM recording_clips WHERE object_key = $1`, key)
	}
	hour := 0
	collated := func(rec int, key string, source int64) {
		hour++
		batch := fmt.Sprintf("nlwb%d", hour)
		p.exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1,$2,$3,2,$4,'2026-10-06',10,'collated',$5,repeat('a',64),'{}',1,1,0,0,0)`, 950+hour,
			fmt.Sprintf("%s__recording-%d__date-2026-10-06__hour-10__generation-2", batch, rec), batch, rec,
			"joined/"+batch+"/manifest.json")
		p.exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,
 end_at,source_clip_ids,r2_verified_at) VALUES ($1,1,1,$2,'S/October/06/nlwb/'||md5($2),10,repeat('c',64),'2026-10-06T14:00:00Z',
 '2026-10-06T14:01:00Z',ARRAY[$3::bigint],now())`, 950+hour, key, source)
	}
	path := func(folder, rest string) string { return "managed/acct-1/" + folder + "/" + rest }
	const oct6 = "October/06-Tuesday/t_2026_October_W1_Tuesday_hour_14.mp4"
	on9 := func(key string) string { clip(90, key); return key }
	hexKey := func(c string) string { return "joined/nlwb/objects/" + strings.Repeat(c, 64) + ".mp4" }
	for _, c := range []struct {
		name     string
		key      string
		recorded *int64
		leaves   bool
	}{
		{"control: clip on 9, recorded 9", on9("managed/b/control.mp4"), ptr(9), true},
		{"clip on a stream-less recording", func() string { clip(191, "managed/b/a.mp4"); return "managed/b/a.mp4" }(), ptr(9), false},
		{"collation hour on a stream-less recording", func() string {
			collated(191, hexKey("b"), clip(90, "managed/b/b-src.mp4"))
			return hexKey("b")
		}(), ptr(9), false},
		{"collated source on windowed stream 7", func() string {
			collated(90, hexKey("c"), clip(70, "managed/b/c-src.mp4"))
			return hexKey("c")
		}(), ptr(9), false},
		{"managed path to a stream-less recording", on9(path("nullfolder", oct6)), ptr(9), false},
		{"managed path to windowed stream 7", on9(path("winfolder", oct6)), ptr(9), false},
		{"managed path to stream 9", on9(path("ninefolder", oct6)), ptr(9), true},
		{"managed path to a folder with no recording", on9(path("nofolder", oct6)), ptr(9), false},
		{"managed path with an impossible date", on9(path("ninefolder", "February/30-Monday/t_2026_February_W5_Monday_hour_14.mp4")), ptr(9), false},
		{"recorded stream 7 (window), clip on 9", on9("managed/b/f.mp4"), ptr(7), false},
		{"clip on windowed stream 7", func() string { clip(70, "managed/b/g.mp4"); return "managed/b/g.mp4" }(), ptr(9), false},
		{"clip on stream 8 (window, in load)", func() string { clip(80, "managed/b/n.mp4"); return "managed/b/n.mp4" }(), ptr(9), false},
		{"recorded NULL, clip on 9", on9("managed/b/h.mp4"), nil, true},
		{"joined artifact on a stream-less recording", func() string {
			p.exec(`INSERT INTO recording_joined_stream_days(id,batch_record_id,batch_recording_id,account_id,connection_id,batch_id,
 recording_id,local_date,date_ordinal,recording_job_id,scheduled_start_at,scheduled_end_at,completed_at,source_clip_count,source_bytes,
 source_snapshot_sha256) VALUES (960,1,1,47,13,'kev3',191,'2026-10-06',1,1,'2026-10-06T04:00:00Z','2026-10-07T04:00:00Z',
 '2026-10-07T04:00:00Z',0,0,repeat('a',64))`)
			p.exec(`INSERT INTO recording_joined_artifacts(batch_record_id,account_id,connection_id,batch_id,scope_kind,scope_id,stream_day_id,
 artifact_kind,relative_path,object_key,content_type,expected_size_bytes,expected_sha256,canonical_bytes,publication_state)
 VALUES (1,47,13,'kev3','ledger','960',960,'allocation_ledger','l.json','managed/b/j.mp4','application/json',2,
 encode(sha256('{}'::bytea),'hex'),'{}'::bytea,'sealed')`)
			return on9("managed/b/j.mp4")
		}(), ptr(9), false},
		{"batch-level joined artifact (no stream day), clip on 9", func() string {
			p.exec(`INSERT INTO recording_joined_artifacts(batch_record_id,account_id,connection_id,batch_id,scope_kind,scope_id,
 artifact_kind,relative_path,object_key,content_type,expected_size_bytes,expected_sha256,canonical_bytes,publication_state)
 VALUES (1,47,13,'kev3','batch_index','kev3','batch_index','bi.json','managed/b/bi.mp4','application/json',2,
 encode(sha256('{}'::bytea),'hex'),'{}'::bytea,'sealed')`)
			return on9("managed/b/bi.mp4")
		}(), ptr(9), false},
		{"no catalog row", "managed/b/none.mp4", ptr(9), false},
	} {
		var leaves bool
		okKEV3(t, c.name, p.conn.QueryRow(p.ctx, `SELECT ke_v3_no_live_window($1, $2) IS NOT NULL`, c.key, c.recorded).Scan(&leaves))
		if leaves != c.leaves {
			t.Errorf("%s: leaves %v, want %v", c.name, leaves, c.leaves)
		}
	}
}

func ptr(n int64) *int64 { return &n }
