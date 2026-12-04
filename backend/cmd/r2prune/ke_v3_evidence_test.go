package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// keV3Unit is one NAS day unit as the evidence reads it; base() passes both evidence kinds for one 10-byte file.
type keV3Unit struct {
	plan, stream    int64
	dir, day, state string
	attempt         int
	token           any // nil: no token
	expires         any // nil: no outstanding permit
	files, bytes    int64
	dropped         int
	names           []map[string]any // nil: no names list
	entries         []map[string]any // nil: no exact permit entries
	receipts        []map[string]any
}

func keV3Entry(name string, size int64) map[string]any {
	return map[string]any{"name": name, "size_bytes": size, "sidecar": false}
}

func keV3BaseUnit(dir, base string) keV3Unit {
	files := []map[string]any{keV3Entry(base, 10), keV3Entry("other.mp4", 20)}
	return keV3Unit{plan: 1, stream: 7, dir: dir, day: "2026-10-01", state: "deleted", attempt: 1, token: strings.Repeat("7", 64),
		files: 2, bytes: 30, names: []map[string]any{{"name": base, "size_bytes": 10}, {"name": "other.mp4", "size_bytes": 20}},
		entries: files, receipts: []map[string]any{{"attempt": 1, "outcome": "deleted", "refusal": "", "client_version": "r2-copy-v8-day-accounted",
			"media_files": 2, "media_bytes": 30, "sidecar_files": 0, "sidecar_bytes": 0, "remaining_files": 0, "removed": files,
			"remaining": []map[string]any{}}}}
}

// keV3Legacy makes u the historical counts-only shape: no permit entries and no removed or remaining lists.
func keV3Legacy(u *keV3Unit) {
	u.entries = nil
	delete(u.receipts[0], "removed")
	delete(u.receipts[0], "remaining")
}

// keV3JSON is v as raw JSON (pgx would encode a Go string as a JSON string), and SQL NULL for a nil slice.
func keV3JSON(v any) any {
	b, _ := json.Marshal(v)
	if string(b) == "null" {
		return nil
	}
	return b
}

// keV3AddUnit seeds u as day unit ordinal.
func keV3AddUnit(exec func(string, ...any), ordinal int, u keV3Unit) {
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state,attempt,permit_token_sha256,
 permit_expires_at,dropped_names,names,permit_entries,receipts) VALUES ($1,$2,$3,$4,$5::date,$6,$7,$8,$9,$10,$11::timestamptz,$12,$13::jsonb,$14::jsonb,$15::jsonb)`,
		u.plan, ordinal, u.stream, u.dir, u.day, u.files, u.bytes, u.state, u.attempt, u.token, u.expires, u.dropped,
		keV3JSON(u.names), keV3JSON(u.entries), keV3JSON(u.receipts))
}

// TestKEV3NASTerminalEvidencePostgres: every (key, unit) pair 0333's dir joins find gets exactly one cause, or a
// kind when it passes; exact_partition wins when both kinds pass; each rule alone holds the pair.
func TestKEV3NASTerminalEvidencePostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,mode)
 VALUES (2,47,13,'kev3-open','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',$1,1,1,10,'dry_run')`, strings.Repeat("e", 64))
	col := "joined/kev3/objects/" + strings.Repeat("c", 64) + ".mp4"
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,
 manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(1,'kev3__recording-70__date-2026-10-01__hour-01__generation-2','kev3',2,70,'2026-10-01',1,'collated','joined/kev3/manifest.json',
 repeat('a',64),'{}',1,1,0,0,0)`)
	exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,
 source_clip_ids,r2_verified_at) SELECT 1,1,1,$1,'S7/October/01/col.mp4',10,repeat('c',64),'2026-10-01T14:00:00Z','2026-10-01T14:01:00Z',
 ARRAY[id],now() FROM recording_clips WHERE object_key='managed/k/a.mp4'`, col)
	ordinal := 100
	type want struct{ kind, cause string }
	judge := func(key string, stream int64, size int64, u keV3Unit) want {
		t.Helper()
		ordinal++
		keV3AddUnit(exec, ordinal, u)
		var kind, cause *string
		if err := conn.QueryRow(ctx, `SELECT e.kind::text, e.cause::text FROM ke_v3_nas_terminal_evidence(ARRAY[$1], ARRAY[$2::bigint],
 ARRAY['2026-10-01'::date], ARRAY['2026-10-01'::date], ARRAY[$3::bigint]) e
 JOIN nas_cleanup_day_units u ON u.id = e.unit_id WHERE u.ordinal = $4`, key, stream, size, ordinal).Scan(&kind, &cause); err != nil {
			t.Fatalf("unit %d: %v", ordinal, err)
		}
		exec(`DELETE FROM nas_cleanup_day_units WHERE ordinal=$1`, ordinal)
		var w want
		if kind != nil {
			w.kind = *kind
		}
		if cause != nil {
			w.cause = *cause
		}
		return w
	}
	const clip, clipDir, colDir = "managed/k/a.mp4", "S7/October/01", "joined/S7/October/01"
	mut := func(u keV3Unit, f func(*keV3Unit)) keV3Unit { f(&u); return u }
	rename := func(u *keV3Unit, from, to string) {
		for _, l := range [][]map[string]any{u.names, u.entries} {
			for _, e := range l {
				if e["name"] == from {
					e["name"] = to
				}
			}
		}
	}
	for _, c := range []struct {
		name         string
		key          string
		stream, size int64
		unit         keV3Unit
		want         want
	}{
		{"both kinds pass: exact wins", clip, 7, 10, keV3BaseUnit(clipDir, "a.mp4"), want{kind: "exact_partition"}},
		{"counts-only: legacy", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), keV3Legacy), want{kind: "legacy_names_terminal"}},
		// Exact evidence present but contradicting or incomplete never falls back to the names (fence owner, Dec 4).
		{"permit entries without the receipt's lists", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			delete(u.receipts[0], "removed")
			delete(u.receipts[0], "remaining")
		}), want{cause: "no_terminal_proof"}},
		{"receipt lists without permit entries", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.entries = nil }), want{cause: "no_terminal_proof"}},
		{"exact partition contradicts matching names", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			files := []map[string]any{keV3Entry("a.mp4", 11), keV3Entry("other.mp4", 19)}
			u.entries, u.receipts[0]["removed"] = files, files
		}), want{cause: "no_terminal_proof"}},
		{"current 0332 serve-check receipt", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			u.receipts[0]["client_version"] = "r2-copy-v8-serve-check"
		}), want{kind: "exact_partition"}},
		{"collated output passes", col, 7, 10, keV3BaseUnit(colDir, "col.mp4"), want{kind: "exact_partition"}},
		{"wrong basename, right size", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { rename(u, "a.mp4", "z.mp4") }), want{cause: "no_terminal_proof"}},
		{"custody size is not the catalog size", clip, 7, 11, keV3BaseUnit(clipDir, "a.mp4"), want{cause: "size_mismatch"}},
		{"custody stream is not the catalog stream", clip, 8, 10, keV3BaseUnit(clipDir, "a.mp4"), want{cause: "ambiguous_identity"}},
		{"collated dir on another stream", col, 7, 10, mut(keV3BaseUnit(colDir, "col.mp4"), func(u *keV3Unit) { u.stream = 8 }), want{cause: "wrong_stream"}},
		{"same dir, another day", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.day = "2026-10-02" }), want{cause: "off_date"}},
		{"plan not retired", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.plan = 2 }), want{cause: "plan_not_retired"}},
		{"permit outstanding", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.expires = "2099-01-01T00:00:00Z" }), want{cause: "permit_outstanding"}},
		{"not deleted", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.state = "retired" }), want{cause: "not_deleted"}},
		{"attempt 2", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.attempt = 2 }), want{cause: "not_attempt_one"}},
		{"two receipts", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.receipts = append(u.receipts, u.receipts[0]) }), want{cause: "not_one_receipt"}},
		{"no token", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.token = nil }), want{cause: "bad_token"}},
		{"receipt not deleted", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			u.receipts = []map[string]any{{"attempt": 1, "outcome": "partial", "refusal": "", "client_version": "r2-copy-v8-day-accounted",
				"media_files": 1, "media_bytes": 20, "sidecar_files": 0, "sidecar_bytes": 0, "remaining_files": 1,
				"removed": []map[string]any{keV3Entry("other.mp4", 20)}, "remaining": []map[string]any{keV3Entry("a.mp4", 10)}}}
		}), want{cause: "receipt_not_deleted"}},
		{"dropped names", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { keV3Legacy(u); u.dropped = 1 }), want{cause: "no_terminal_proof"}},
		{"duplicate names", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			keV3Legacy(u)
			u.names = []map[string]any{{"name": "a.mp4", "size_bytes": 10}, {"name": "a.mp4", "size_bytes": 20}}
		}), want{cause: "no_terminal_proof"}},
		{"names short of the admitted files", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			keV3Legacy(u)
			u.names = u.names[:1]
		}), want{cause: "no_terminal_proof"}},
		{"names longer than the admitted files (same bytes)", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			keV3Legacy(u)
			u.names = append(u.names, map[string]any{"name": "zero.mp4", "size_bytes": 0})
		}), want{cause: "no_terminal_proof"}},
		{"no names list and no exact entries", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { keV3Legacy(u); u.names = nil }), want{cause: "no_terminal_proof"}},
		{"exact entry of another size", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			files := []map[string]any{keV3Entry("a.mp4", 11), keV3Entry("other.mp4", 19)}
			u.names, u.entries, u.receipts[0]["removed"] = nil, files, files
		}), want{cause: "no_terminal_proof"}},
		{"exact entry is a sidecar", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			side := keV3Entry("a.mp4", 10)
			side["sidecar"] = true
			files := []map[string]any{side, keV3Entry("other.mp4", 20)}
			u.entries, u.receipts[0]["removed"] = files, files
			u.receipts[0]["media_files"], u.receipts[0]["media_bytes"], u.receipts[0]["sidecar_files"], u.receipts[0]["sidecar_bytes"] = 1, 20, 1, 10
		}), want{cause: "no_terminal_proof"}},
		{"legacy media files differ", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			keV3Legacy(u)
			u.receipts[0]["media_files"] = 3
		}), want{cause: "no_terminal_proof"}},
		{"legacy media bytes differ", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			keV3Legacy(u)
			u.receipts[0]["media_bytes"] = 31
		}), want{cause: "no_terminal_proof"}},
		{"names sum to other bytes", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) {
			keV3Legacy(u)
			u.names = []map[string]any{{"name": "a.mp4", "size_bytes": 10}, {"name": "other.mp4", "size_bytes": 21}}
		}), want{cause: "no_terminal_proof"}},
		{"receipt of attempt 2", clip, 7, 10, mut(keV3BaseUnit(clipDir, "a.mp4"), func(u *keV3Unit) { u.receipts[0]["attempt"] = 2 }), want{cause: "not_one_receipt"}},
	} {
		if got := judge(c.key, c.stream, c.size, c.unit); got != c.want {
			t.Errorf("%s: got %+v, want %+v", c.name, got, c.want)
		}
	}
	// R10: a unit of another stream in the key's directory holds it on that day only.
	for _, day := range []struct{ date, want string }{{"2026-10-01", "ambiguous_identity"}, {"2026-10-02", ""}} {
		exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state) VALUES (1,95,8,$1,$2,1,10,'retired')`, clipDir, day.date)
		if got := judge(clip, 7, 10, keV3BaseUnit(clipDir, "a.mp4")); got.cause != day.want {
			t.Errorf("another stream's unit in the directory on %s: got %+v, want cause %q", day.date, got, day.want)
		}
		exec(`DELETE FROM nas_cleanup_day_units WHERE ordinal=95`)
	}
	// A key with a second catalog row, even an agreeing one (a joined artifact on the same stream and day), is ambiguous.
	exec(`INSERT INTO recording_joined_stream_days(id,batch_record_id,batch_recording_id,account_id,connection_id,batch_id,recording_id,
 local_date,date_ordinal,recording_job_id,scheduled_start_at,scheduled_end_at,completed_at,source_clip_count,source_bytes,source_snapshot_sha256)
 VALUES (900,1,1,47,13,'kev3',70,'2026-10-01',1,1,'2026-10-01T04:00:00Z','2026-10-02T04:00:00Z','2026-10-02T04:00:00Z',0,0,repeat('a',64))`)
	exec(`INSERT INTO recording_joined_artifacts(batch_record_id,account_id,connection_id,batch_id,scope_kind,scope_id,stream_day_id,
 artifact_kind,relative_path,object_key,content_type,expected_size_bytes,expected_sha256,canonical_bytes,publication_state)
 VALUES (1,47,13,'kev3','ledger','900',900,'allocation_ledger','l.json',$1,'application/json',2,encode(sha256('{}'::bytea),'hex'),'{}'::bytea,'sealed')`, clip)
	if got := judge(clip, 7, 10, keV3BaseUnit(clipDir, "a.mp4")); got != (want{cause: "ambiguous_identity"}) {
		t.Errorf("two catalog rows: got %+v", got)
	}
	exec(`DELETE FROM recording_joined_artifacts WHERE stream_day_id=900`)
	exec(`DELETE FROM recording_joined_stream_days WHERE id=900`)
	// Every pair carries an evidence hash that moves with any input of its unit.
	var a, b string
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state) VALUES (1,90,7,$1,'2026-10-01',1,10,'retired')`, clipDir)
	hash := func() (h string) {
		t.Helper()
		if err := conn.QueryRow(ctx, `SELECT e.evidence_sha256 FROM ke_v3_nas_terminal_evidence(ARRAY[$1], ARRAY[7::bigint], ARRAY['2026-10-01'::date],
 ARRAY['2026-10-01'::date], ARRAY[10::bigint]) e JOIN nas_cleanup_day_units u ON u.id=e.unit_id WHERE u.ordinal=90`, clip).Scan(&h); err != nil {
			t.Fatal(err)
		}
		return h
	}
	a = hash()
	exec(`UPDATE nas_cleanup_day_units SET names='[{"name":"q.mp4","size_bytes":10}]' WHERE ordinal=90`)
	if b = hash(); a == b || len(a) != 64 {
		t.Fatalf("evidence hash did not move with the unit's names: %s %s", a, b)
	}
}
