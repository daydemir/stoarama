package main

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// KE V3 phase 2b (0337, phase2b-design-v3.7 §Build order 5) on real PostgreSQL: each typed class positive and
// negative, a key needing three classes, B1 and B2, the custody transfer's refusals, the publication freeze matrix as
// retire and record see it, the K source rules and the K deleter, and the generic wire unchanged.

const keV3Endpoint = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"

// keV3P2 is one phase-2b schema: the fence on keV3Endpoint, its own clips on stream 7 outside the live window, and
// helpers that seed the holds each class waives.
type keV3P2 struct {
	t    *testing.T
	ctx  context.Context
	cfg  *pgx.ConnConfig
	exec func(string, ...any)
	conn *pgx.Conn
}

func newKEV3P2(t *testing.T) *keV3P2 {
	t.Helper()
	ctx, cfg, exec := keV3Schema(t)
	keV3Fence(exec, keV3Endpoint)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	for _, table := range []string{"storage_survivor_reservations", "nas_cleanup_ke_receipts"} {
		exec("ALTER TABLE " + table + " DISABLE TRIGGER ALL") // their guards need the real keep-20 view and loaders
	}
	return &keV3P2{t, ctx, cfg, exec, conn}
}

// clip catalogues key on stream 7 on Oct day d (New York), outside the live keep-20 window, and returns its member.
func (p *keV3P2) clip(key string, d int) keV3Member {
	p.t.Helper()
	day := time.Date(2026, 10, d, 14, 0, 0, 0, time.UTC)
	p.exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (70,1,'e','stoarama',$1,10,$2,$2,$2::timestamptz+interval '1 minute',$3)`,
		key, day, "S7/October/"+day.Format("02")+"/"+key[strings.LastIndex(key, "/")+1:])
	return keV3Member{key, 10, strings.Repeat("a", 32), 7, day.Format("2006-01-02"), day.Format("2006-01-02")}
}

func (p *keV3P2) id(q string, args ...any) (id int64) {
	p.t.Helper()
	if err := p.conn.QueryRow(p.ctx, q, args...).Scan(&id); err != nil {
		p.t.Fatal(q, err)
	}
	return id
}

// pageLink holds key as a delivery page link (protect.sql's page_link; 0337's page_link reason).
func (p *keV3P2) pageLink(key string) {
	p.exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind) VALUES ('stoarama',$1,$2,10,70,'timeline')`,
		key, strings.Repeat("a", 32))
}

// reservation adds key's permanent R2 reservation (raw, on its own clip unless source names another key's) and
// returns its id.
func (p *keV3P2) reservation(key, bucket, endpoint, source string) int64 {
	p.t.Helper()
	return p.id(`INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,
 etag,manifest_sha256) SELECT 'r2',$2,$3,$1,'raw',c.id,10,repeat('c',64),repeat('a',32),repeat('d',64) FROM recording_clips c
 WHERE c.object_key=$4 RETURNING id`, key, bucket, endpoint, source)
}

// keReceipt adds a NAS KE receipt of evidence kind for key, naming reservation res (0: none), and returns its id.
func (p *keV3P2) keReceipt(key, kind string, res int64) int64 {
	p.t.Helper()
	return p.id(`INSERT INTO nas_cleanup_ke_receipts(phase,clip_id,verdict,object_key,evidence_kind,raw_reservation_id,expected_size,expected_etag)
 SELECT 'admission',c.id,'present',$1,$2,nullif($3,0),10,repeat('a',32) FROM recording_clips c WHERE c.object_key=$1 RETURNING id`, key, kind, res)
}

// transferPlan is keV3TransferPlan for m alone, waived by classes.
func (p *keV3P2) transferPlan(m keV3Member, classes ...keV3Class) string {
	p.t.Helper()
	by := map[string][]string{}
	for _, c := range classes {
		by[m.key] = append(by[m.key], c.String())
	}
	plan, err := keV3TransferPlan(p.ctx, p.conn, []keV3Custody{{Key: m.key, Size: m.size, ETag: m.etag, Stream: m.stream,
		FirstDay: m.from, LastDay: m.to}}, by, keV3Endpoint)
	okKEV3(p.t, "transfer plan", err)
	return plan
}

// committedTransfers is keV3CommittedTransfers for the receipt holding key.
func (p *keV3P2) committedTransfers(key string) string {
	p.t.Helper()
	var members string
	okKEV3(p.t, "receipt", p.conn.QueryRow(p.ctx, `SELECT x.members_sha256 FROM ke_v3_receipts x JOIN ke_v3_custody c ON c.receipt_id=x.id
 WHERE c.object_key=$1`, key).Scan(&members))
	got, err := keV3CommittedTransfers(p.ctx, p.conn, members)
	okKEV3(p.t, "committed transfers", err)
	return got
}

func (p *keV3P2) record(members []keV3Member, classes ...keV3Class) error {
	return keV3Record(p.ctx, p.conn, members, func(r *keV3Receipt) { r.Classes = classes })
}

func (p *keV3P2) refusal(key string) string {
	p.t.Helper()
	var why *string
	if err := p.conn.QueryRow(p.ctx, `SELECT x.why FROM ke_v3_custody c, ke_v3_refusals(ARRAY[c.object_key], ARRAY[c.stream_id],
 ARRAY[c.first_day], ARRAY[c.last_day]) x WHERE c.object_key=$1`, key).Scan(&why); err != nil {
		p.t.Fatal(err)
	}
	if why == nil {
		return ""
	}
	return *why
}

// waivers is each recorded waiver of key as "class reason source ruling-prefix", in order.
func (p *keV3P2) waivers(key string) string {
	p.t.Helper()
	var got *string
	if err := p.conn.QueryRow(p.ctx, `SELECT string_agg(w.class || ' ' || w.reason || ' ' || w.source_id || ' ' || left(w.ruling_sha256, 8),
 ',' ORDER BY w.class::text COLLATE "C", w.reason::text COLLATE "C") FROM ke_v3_waivers w JOIN ke_v3_custody c ON c.id=w.custody_id WHERE c.object_key=$1`, key).Scan(&got); err != nil {
		p.t.Fatal(err)
	}
	if got == nil {
		return ""
	}
	return *got
}

func wantKEV3Err(t *testing.T, name string, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("%s: want %q, got %v", name, want, err)
	}
}

func okKEV3(t *testing.T, name string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}

// TestKEV3Phase2bClassesPostgres: each 2b class waives exactly its own reasons, only by its live predicate, only in the
// record's one statement; a key needing three classes records with all three; B1 and B2 stay.
func TestKEV3Phase2bClassesPostgres(t *testing.T) {
	p := newKEV3P2(t)
	t.Run("not_live_served", func(t *testing.T) {
		m := p.clip("managed/k/served-old.mp4", 6)
		p.pageLink(m.key)
		wantKEV3Err(t, "no class", p.record([]keV3Member{m}), "may not enter V3 custody: page_link")
		// Unfrozen, the class has no candidate: the page link still refuses.
		wantKEV3Err(t, "unfrozen", p.record([]keV3Member{m}, keV3NotLiveServed), "may not enter V3 custody: page_link")
		keV3FreezePin(p.exec)
		okKEV3(t, "frozen", p.record([]keV3Member{m}, keV3NotLiveServed))
		if got := p.waivers(m.key); got != "not_live_served page_link 0 88e288c9" || p.refusal(m.key) != "" {
			t.Fatalf("waivers %q refusal %q", got, p.refusal(m.key))
		}
		// The waiver lives only while the freeze row names the pin: a missing row lapses it.
		p.exec(`ALTER TABLE publication_freeze DISABLE TRIGGER publication_freeze_rows`)
		p.exec(`CREATE TABLE pg_temp.freeze_saved AS SELECT * FROM publication_freeze`)
		p.exec(`DELETE FROM publication_freeze`)
		if why := p.refusal(m.key); why != "page_link" {
			t.Fatalf("missing freeze row: refusal %q", why)
		}
		p.exec(`INSERT INTO publication_freeze SELECT * FROM pg_temp.freeze_saved`)
		p.exec(`ALTER TABLE publication_freeze ENABLE ALWAYS TRIGGER publication_freeze_rows`)
		if why := p.refusal(m.key); why != "" {
			t.Fatalf("restored freeze row: refusal %q", why)
		}
	})
	t.Run("owner_keep_prefix", func(t *testing.T) {
		m := p.clip("joined/ke-no-clock-e5-20261130/k1.mp4", 7)
		wantKEV3Err(t, "no class", p.record([]keV3Member{m}), "may not enter V3 custody: owner_keep_prefix")
		okKEV3(t, "class", p.record([]keV3Member{m}, keV3OwnerKeepPrefix))
		if got := p.waivers(m.key); got != "owner_keep_prefix owner_keep_prefix 0 88e288c9" || p.refusal(m.key) != "" {
			t.Fatalf("waivers %q refusal %q", got, p.refusal(m.key))
		}
		// Another owner prefix (raw/stream/78/, Deniz's thesis data) is never this class's.
		other := p.clip("raw/stream/78/k2.mp4", 8)
		wantKEV3Err(t, "thesis prefix", p.record([]keV3Member{other}, keV3OwnerKeepPrefix), "may not enter V3 custody: owner_keep_prefix")
	})
	t.Run("B1 recovery cohort under the prefix stays", func(t *testing.T) {
		src := p.clip("managed/n/b1-src.mp4", 6)
		const hour = 501
		p.exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1,'kev3b1__recording-70__date-2026-10-06__hour-10__generation-2','kev3b1',2,70,'2026-10-06',10,'collated','joined/kev3b1/manifest.json',
 repeat('a',64),'{}',1,1,0,0,0)`, hour)
		key := "joined/ke-no-clock-e5-20261130/objects/" + strings.Repeat("b1", 32) + ".mp4"
		p.exec(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,
 source_clip_ids,r2_verified_at) SELECT $1,1,1,$2,'S7/October/06/b1/out.mp4',10,repeat('c',64),'2026-10-06T14:00:00Z','2026-10-06T14:01:00Z',
 ARRAY[id],now() FROM recording_clips WHERE object_key=$3`, hour, key, src.key)
		p.exec(`INSERT INTO collation_v2_recovery_scope(batch_id,recording_id,local_date,reason) VALUES ('kev3b1',70,'2026-10-06','test cohort')`)
		m := keV3Member{key, 10, src.etag, 7, "2026-10-06", "2026-10-06"}
		wantKEV3Err(t, "recovery cohort", p.record([]keV3Member{m}, keV3OwnerKeepPrefix, keV3NotLiveServed, keV3Transfer, keV3TwinKEReceipt),
			"may not enter V3 custody: recovery_active")
	})
	t.Run("B2 a key with no identity or no window row stays", func(t *testing.T) {
		nowin := keV3Member{"managed/k/nowin.mp4", 10, strings.Repeat("a", 32), 9, "2026-10-01", "2026-10-01"}
		all := keV3Classes{keV3NASTerminal, keV3NotLiveServed, keV3OwnerKeepPrefix, keV3Transfer, keV3TwinKEReceipt}
		why, err := keV3Refusals(p.ctx, p.conn, []keV3Custody{{Key: "managed/k/ghost.mp4", Size: 10, ETag: nowin.etag},
			{Key: nowin.key, Size: 10, ETag: nowin.etag}}, nil, nil, all, keV3Endpoint)
		okKEV3(t, "judge", err)
		if why["managed/k/ghost.mp4"] != "no_identity" || why[nowin.key] != "no_window_row" {
			t.Fatalf("B2 refusals %v", why)
		}
	})
	t.Run("v3_transfer", func(t *testing.T) {
		m := p.clip("managed/k/raw-survivor.mp4", 9)
		res := p.reservation(m.key, "stoarama", keV3Endpoint, m.key)
		wantKEV3Err(t, "no class", p.record([]keV3Member{m}), "may not enter V3 custody: survivor_reservation")
		// transfers.tsv names the predecessor: one replaced after review keeps key, size, ETag and count, and still
		// changes the plan an apply must match.
		reviewed := p.transferPlan(m, keV3Transfer)
		if reviewed != m.key+"\tv3_transfer\t"+strconv.FormatInt(res, 10)+"\n" {
			t.Fatalf("plan %q", reviewed)
		}
		p.exec(`DELETE FROM storage_survivor_reservations WHERE id=$1`, res) // the fixture runs with its guard off
		res = p.reservation(m.key, "stoarama", keV3Endpoint, m.key)
		plan := p.transferPlan(m, keV3Transfer)
		if plan == reviewed || plan != m.key+"\tv3_transfer\t"+strconv.FormatInt(res, 10)+"\n" {
			t.Fatalf("a replaced predecessor left the plan %q (reviewed %q)", plan, reviewed)
		}
		okKEV3(t, "class", p.record([]keV3Member{m}, keV3Transfer))
		if got := p.committedTransfers(m.key); got != plan {
			t.Fatalf("committed transfers %q, plan %q", got, plan)
		}
		if got := p.waivers(m.key); got != "v3_transfer survivor_reservation 0 88e288c9" || p.refusal(m.key) != "" {
			t.Fatalf("waivers %q refusal %q", got, p.refusal(m.key))
		}
		if pred := p.id(`SELECT t.predecessor_id FROM ke_v3_survivor_transfers t JOIN ke_v3_custody c ON c.id=t.custody_id
 WHERE c.object_key=$1 AND t.receipt_id=c.receipt_id`, m.key); pred != res {
			t.Fatalf("transfer names %d, want %d", pred, res)
		}
		// The reservation itself is never updated: its permanent set is unchanged, only its custody moved.
		if n := p.id(`SELECT count(*) FROM storage_survivor_reservations WHERE id=$1 AND location=$2 AND store='r2'`, res, m.key); n != 1 {
			t.Fatal("the predecessor reservation changed")
		}
		// Append-only.
		_, err := p.conn.Exec(p.ctx, `DELETE FROM ke_v3_survivor_transfers`)
		wantKEV3Err(t, "delete", err, "append-only")
		// A duplicate transfer of the same predecessor is refused.
		other := p.clip("managed/k/dup.mp4", 10)
		okKEV3(t, "plain", p.record([]keV3Member{other}))
		err = pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
			_, err := tx.Exec(p.ctx, `INSERT INTO ke_v3_survivor_transfers(predecessor_id,custody_id,receipt_id)
 SELECT $1,c.id,c.receipt_id FROM ke_v3_custody c WHERE c.object_key=$2`, res, other.key)
			return err
		})
		wantKEV3Err(t, "duplicate", err, "duplicate key")
	})
	t.Run("transfer refusals", func(t *testing.T) {
		// Wrong endpoint or wrong catalog source: no predecessor, so the class has no candidate.
		ep := p.clip("managed/k/t-endpoint.mp4", 11)
		p.reservation(ep.key, "stoarama", strings.Repeat("f", 64), ep.key)
		wantKEV3Err(t, "wrong endpoint", p.record([]keV3Member{ep}, keV3Transfer), "may not enter V3 custody: survivor_reservation")
		src := p.clip("managed/k/t-source.mp4", 12)
		p.reservation(src.key, "stoarama", keV3Endpoint, "managed/k/a.mp4")
		wantKEV3Err(t, "wrong source", p.record([]keV3Member{src}, keV3Transfer), "may not enter V3 custody: survivor_reservation")
		// The statement's transfer must be exactly its sealed custody's: tampered predecessor, receipt or statement refuse.
		m := p.clip("managed/k/t-tamper.mp4", 13)
		p.reservation(m.key, "stoarama", keV3Endpoint, m.key)
		bucket := p.clip("managed/k/t-bucket.mp4", 14)
		elsewhere := p.reservation(bucket.key, "other-bucket", keV3Endpoint, bucket.key)
		tampered := func(old, new string) error {
			t.Helper()
			if strings.Count(keV3RecordSQL, old) != 1 {
				t.Fatalf("tamper %q does not occur once", old)
			}
			rec := keV3Rec([]keV3Member{m}, func(r *keV3Receipt) { r.Classes = keV3Classes{keV3Transfer} })
			return pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
				_, err := tx.Exec(p.ctx, strings.Replace(keV3RecordSQL, old, new, 1),
					keV3RecordArgs(rec, 1, 10, keV3MembersSHA(rec.Members))...)
				return err
			})
		}
		const pred = "SELECT ke_v3_predecessor(m.k, m.sz, m.e, $1, m.s, m.f, m.l), c.id, r.id"
		wantKEV3Err(t, "wrong bucket", tampered(pred, "SELECT "+itoa(elsewhere)+", c.id, r.id"), "is not a stoarama R2 reservation")
		wantKEV3Err(t, "wrong receipt", tampered(pred, "SELECT ke_v3_predecessor(m.k, m.sz, m.e, $1, m.s, m.f, m.l), c.id, "+
			"(SELECT min(id) FROM ke_v3_receipts)"), "is not the exact same-statement transfer")
		// Without its same-statement transfer the v3_transfer waiver is not live, so the custody admission refuses the key.
		wantKEV3Err(t, "split statement", tampered("ev.class::text = 'v3_transfer') RETURNING 1", "ev.class::text = 'v3_transfer') AND false RETURNING 1"),
			"may not enter V3 custody: survivor_reservation")
		// An orphan transfer, written after its custody's statement, refuses at commit.
		plain := p.clip("managed/k/t-orphan.mp4", 15)
		okKEV3(t, "plain", p.record([]keV3Member{plain}))
		orphan := p.reservation(p.clip("managed/k/t-orphan-res.mp4", 16).key, "stoarama", keV3Endpoint, "managed/k/t-orphan-res.mp4")
		err := pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
			_, err := tx.Exec(p.ctx, `INSERT INTO ke_v3_survivor_transfers(predecessor_id,custody_id,receipt_id)
 SELECT $1,c.id,c.receipt_id FROM ke_v3_custody c WHERE c.object_key=$2`, orphan, plain.key)
			return err
		})
		wantKEV3Err(t, "orphan", err, "is not the exact same-statement transfer")
		var n int64
		okKEV3(t, "count", p.conn.QueryRow(p.ctx, `SELECT count(*) FROM ke_v3_custody WHERE object_key=$1`, m.key).Scan(&n))
		if n != 0 {
			t.Fatal("a refused transfer recorded custody")
		}
	})
	t.Run("twin_ke_receipt and three classes", func(t *testing.T) {
		m := p.clip("managed/k/twin.mp4", 17)
		res := p.reservation(m.key, "stoarama", keV3Endpoint, m.key)
		receipt := p.keReceipt(m.key, "raw", res)
		p.pageLink(m.key)
		wantKEV3Err(t, "no twin", p.record([]keV3Member{m}, keV3Transfer, keV3NotLiveServed), "may not enter V3 custody: ke_receipt")
		wantKEV3Err(t, "no transfer", p.record([]keV3Member{m}, keV3TwinKEReceipt, keV3NotLiveServed), "may not enter V3 custody: survivor_reservation")
		okKEV3(t, "three classes", p.record([]keV3Member{m}, keV3NotLiveServed, keV3Transfer, keV3TwinKEReceipt))
		want := "not_live_served page_link 0 88e288c9,twin_ke_receipt ke_receipt " + itoa(receipt) + " 88e288c9,v3_transfer survivor_reservation 0 88e288c9"
		if got := p.waivers(m.key); got != want || p.refusal(m.key) != "" {
			t.Fatalf("waivers %q, want %q; refusal %q", got, want, p.refusal(m.key))
		}
		// A stitched receipt of a transferred raw is never a twin.
		s := p.clip("managed/k/stitched.mp4", 18)
		sres := p.reservation(s.key, "stoarama", keV3Endpoint, s.key)
		p.keReceipt(s.key, "raw", sres)
		p.keReceipt(s.key, "stitched", 0)
		wantKEV3Err(t, "stitched", p.record([]keV3Member{s}, keV3Transfer, keV3TwinKEReceipt), "may not enter V3 custody: ke_receipt")
	})
	t.Run("history and NAS cover", func(t *testing.T) {
		m := p.clip("managed/k/hist.mp4", 19)
		okKEV3(t, "record", p.record([]keV3Member{m}))
		okKEV3(t, "attempt", keV3TestAttempts(p.ctx, p.conn, []string{m.key}, "run-hist-1"))
		p.exec("ALTER TABLE storage_survivor_reservations ENABLE TRIGGER storage_survivor_reservation_guard")
		defer p.exec("ALTER TABLE storage_survivor_reservations DISABLE TRIGGER storage_survivor_reservation_guard")
		_, err := p.conn.Exec(p.ctx, `INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,
 size_bytes,sha256,etag,manifest_sha256) SELECT 'r2','stoarama',$2,$1,'raw',c.id,10,repeat('c',64),repeat('a',32),repeat('d',64)
 FROM recording_clips c WHERE c.object_key=$1`, m.key, keV3Endpoint)
		wantKEV3Err(t, "reservation after attempt", err, "conflicts with R2 retirement history")
		// A transferred KE raw survivor is no longer raw-permit receipt authority (0331's guard; the same exclusion
		// as nas_cleanup_ke_raw_cover's).
		raw := p.clip("managed/k/hist-raw.mp4", 20)
		res := p.id(`INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,
 etag,manifest_sha256,nas_ke_raw,nas_ke_recording_id,nas_ke_stream_id,nas_ke_relative_path,nas_ke_local_date,nas_ke_k_sha256)
 SELECT 'r2','stoarama',$2,$1,'raw',c.id,10,repeat('c',64),repeat('a',32),repeat('d',64),true,70,7,'S7/October/20/hist-raw.mp4',
 '2026-10-20',repeat('f',64) FROM recording_clips c WHERE c.object_key=$1 RETURNING id`, raw.key, keV3Endpoint)
		guarded := func() error {
			p.exec("ALTER TABLE nas_cleanup_ke_receipts ENABLE ALWAYS TRIGGER nas_cleanup_ke_raw_receipt_guard")
			defer p.exec("ALTER TABLE nas_cleanup_ke_receipts DISABLE TRIGGER nas_cleanup_ke_raw_receipt_guard")
			_, err := p.conn.Exec(p.ctx, `INSERT INTO nas_cleanup_ke_receipts(phase,clip_id,verdict,object_key,evidence_kind,raw_reservation_id,
 expected_size,expected_etag) SELECT 'admission',c.id,'present',$1,'raw',$2,10,repeat('a',32) FROM recording_clips c WHERE c.object_key=$1`, raw.key, res)
			return err
		}
		okKEV3(t, "receipt before the transfer", guarded())
		okKEV3(t, "transfer", p.record([]keV3Member{raw}, keV3Transfer, keV3TwinKEReceipt))
		wantKEV3Err(t, "receipt after the transfer", guarded(), "differs from exact reservation")
	})
}

// TestKEV3OwnerKeepStreamPostgres: Deniz's thesis keep streams (raw/stream/<id>/ owner-keep prefixes, seeded by 0220)
// protect their footage wherever it lives. Under every waiver class, owner_keep_stream refuses a managed/ clip of
// stream 78, a collated output on another stream with a stream-78 source clip, and a no-catalog managed path naming a
// stream-78 folder (which no_catalog_identity would otherwise waive). It fires from a catalog tuple alone, from a
// delivery page on a stream-78 recording, and live after record; a key with none of these never carries it.
func TestKEV3OwnerKeepStreamPostgres(t *testing.T) {
	p := newKEV3P2(t)
	keV3FreezePin(p.exec)
	var streams string
	okKEV3(t, "streams", p.conn.QueryRow(p.ctx, `SELECT array_to_string(ke_v3_owner_keep_streams(),',')`).Scan(&streams))
	p.exec(`INSERT INTO nas_media_keep20_effective_windows VALUES (78,'America/New_York',true,'2026-11-10','2026-11-30')`)
	p.exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,stream_id,cron_expr) VALUES (780,1,1,'r780','u',78,'* * * * *')`)
	day := time.Date(2026, 10, 6, 14, 0, 0, 0, time.UTC)
	p.exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (780,1,'e','stoarama','managed/acct-1/recordings/1/78/thesis.mp4',10,$1,$1,$1::timestamptz+interval '1 minute','S78/October/06/thesis.mp4')`, day)
	thesis := keV3Member{"managed/acct-1/recordings/1/78/thesis.mp4", 10, strings.Repeat("a", 32), 78, "2026-10-06", "2026-10-06"}
	all := make([]keV3Class, keV3ClassCount)
	for c := range all {
		all[c] = keV3Class(c)
	}
	wantKEV3Err(t, "thesis raw", p.record([]keV3Member{thesis}, all...), "may not enter V3 custody: owner_keep_stream")
	plain := p.clip("managed/k/ks-plain.mp4", 6)
	mixed := "joined/kev3ks/objects/" + strings.Repeat("d1", 32) + ".mp4"
	p.output(mixed, 611, 70, "2026-10-06", plain.key, thesis.key)
	out := keV3Member{mixed, 10, strings.Repeat("a", 32), 7, "2026-10-06", "2026-10-06"}
	wantKEV3Err(t, "output with a thesis source", p.record([]keV3Member{out}, all...), "may not enter V3 custody: owner_keep_stream")
	clean := "joined/kev3ks/objects/" + strings.Repeat("d2", 32) + ".mp4"
	p.output(clean, 612, 70, "2026-10-06", plain.key)
	var n int
	okKEV3(t, "reasons", p.conn.QueryRow(p.ctx, `SELECT count(*) FROM ke_v3_reasons(ARRAY[$1,$2], ARRAY[7,7]::bigint[],
 ARRAY['2026-10-06','2026-10-06']::date[], ARRAY['2026-10-06','2026-10-06']::date[]) WHERE reason::text='owner_keep_stream'`, clean, plain.key).Scan(&n))
	if !strings.Contains(","+streams+",", ",78,") || n != 0 {
		t.Fatalf("owner keep streams %q; owner_keep_stream on non-thesis keys %d", streams, n)
	}
	has := func(label string, m keV3Member) bool {
		t.Helper()
		var got bool
		okKEV3(t, label, p.conn.QueryRow(p.ctx, `SELECT EXISTS(SELECT 1 FROM ke_v3_reasons(ARRAY[$1], ARRAY[$2]::bigint[], ARRAY[$3]::date[],
 ARRAY[$4]::date[]) WHERE reason::text='owner_keep_stream')`, m.key, m.stream, m.from, m.to).Scan(&got))
		return got
	}
	// The catalog tuple alone: the member claims stream 7, the clip's recording is on 78.
	if !has("tuple", keV3Member{thesis.key, 10, thesis.etag, 7, "2026-10-06", "2026-10-06"}) {
		t.Fatal("a stream-78 catalog tuple did not carry owner_keep_stream")
	}
	// M1: a no-catalog managed path naming a stream-78 folder, outside 78's live keep-20 window (so ke_v3_path_hold is
	// false and no_catalog_identity would waive no_identity).
	p.exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,stream_id,cron_expr,folder_name)
 VALUES (781,1,1,'r781','u',78,'* * * * *','thesisfolder')`)
	ghost := keV3Member{"managed/acct-1/thesisfolder/October/06-Tuesday/t_2026_October_W1_Tuesday_hour_14.mp4", 10, strings.Repeat("a", 32), 0, "", ""}
	var hold bool
	okKEV3(t, "path hold", p.conn.QueryRow(p.ctx, `SELECT ke_v3_path_hold($1)`, ghost.key).Scan(&hold))
	if hold {
		t.Fatal("fixture: the thesis path is a path hold, so it does not test owner_keep_stream")
	}
	wantKEV3Err(t, "thesis path, no catalog row", p.record([]keV3Member{ghost}, all...), "may not enter V3 custody: owner_keep_stream")
	// M2 and live: a recorded plain key gains a delivery page on a stream-78 recording and refuses at the wire.
	live := p.clip("managed/k/ks-live.mp4", 6)
	okKEV3(t, "record plain", p.record([]keV3Member{live}))
	if has("page before", live) || p.refusal(live.key) != "" {
		t.Fatal("plain key carries owner_keep_stream before its page")
	}
	p.exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind) VALUES ('stoarama',$1,$2,10,780,'timeline')`,
		live.key, strings.Repeat("a", 32))
	if !has("page", live) || p.refusal(live.key) == "" {
		t.Fatal("a stream-78 delivery page did not hold the recorded key")
	}
}

// TestKEV3Phase2bFreezePostgres: retire and record need the actual unique freeze row, frozen and complete, at the
// current.json ETag the run read and naming the pinned generation. Each forced state refuses the record's and the
// wire's lock (keV3Frozen), retire's start-of-run judge, an attempt insert, and lapses every pin-bound waiver.
func TestKEV3Phase2bFreezePostgres(t *testing.T) {
	etag := strings.Repeat("e", 32)
	setup := func(t *testing.T) (*keV3P2, keV3Registry) {
		p := newKEV3P2(t)
		keV3PGEnv(t, p.cfg)
		var pin string
		okKEV3(t, "pin", p.conn.QueryRow(p.ctx, `SELECT generation FROM gss_public_generation_pin WHERE singleton`).Scan(&pin))
		okKEV3(t, "plain", p.record([]keV3Member{{"managed/k/a.mp4", 10, strings.Repeat("a", 32), 7, "2026-10-01", "2026-10-01"}}))
		return p, keV3Registry{Live: pin, ETag: etag, Keys: map[string]bool{}}
	}
	freeze := func(p *keV3P2) {
		p.exec(`UPDATE publication_freeze SET frozen=true, frozen_at=now(), current_etag=$1, generation=$2`, etag, mustPin(p))
	}
	lock := func(p *keV3P2, reg keV3Registry) error {
		return pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error { return keV3Frozen(p.ctx, tx, reg) })
	}
	attempt := func(p *keV3P2) error {
		return keV3TestAttempts(p.ctx, p.conn, []string{"managed/k/a.mp4"}, "run-freeze-1")
	}
	refuses := func(t *testing.T, p *keV3P2, reg keV3Registry, why string) {
		t.Helper()
		wantKEV3Err(t, "record and wire lock", lock(p, reg), why)
		_, err := keV3RetireJudge(p.ctx, reg, []string{"managed/k/a.mp4"})
		wantKEV3Err(t, "retire judge", err, why)
		if err := attempt(p); err == nil {
			t.Fatal("an attempt was written without the freeze")
		}
		// Every pin-bound waiver lapses: ke_v3_frozen_pin is NULL (or, with no readable row, an error).
		var pinned *string
		if err := p.conn.QueryRow(p.ctx, `SELECT ke_v3_frozen_pin()`).Scan(&pinned); err == nil && pinned != nil {
			t.Fatalf("ke_v3_frozen_pin %s outside the freeze", *pinned)
		}
	}
	t.Run("frozen", func(t *testing.T) {
		p, reg := setup(t)
		freeze(p)
		okKEV3(t, "lock", lock(p, reg))
		_, err := keV3RetireJudge(p.ctx, reg, []string{"managed/k/a.mp4"})
		okKEV3(t, "judge", err)
		okKEV3(t, "attempt", attempt(p))
		_, err = p.conn.Exec(p.ctx, `UPDATE publication_freeze SET frozen=false`)
		wantKEV3Err(t, "clear after an attempt", err, "cannot be cleared: a KE V3 retire attempt exists")
	})
	t.Run("not frozen", func(t *testing.T) {
		p, reg := setup(t)
		refuses(t, p, reg, "publication freeze unproven (SQLSTATE 55000)")
	})
	t.Run("missing row", func(t *testing.T) {
		p, reg := setup(t)
		freeze(p)
		p.exec(`ALTER TABLE publication_freeze DISABLE TRIGGER publication_freeze_rows; DELETE FROM publication_freeze;
 ALTER TABLE publication_freeze ENABLE ALWAYS TRIGGER publication_freeze_rows`)
		refuses(t, p, reg, "publication freeze unproven (SQLSTATE 55000)")
	})
	t.Run("unreadable row", func(t *testing.T) {
		p, reg := setup(t)
		freeze(p)
		p.exec(`ALTER TABLE publication_freeze RENAME TO publication_freeze_gone`)
		refuses(t, p, reg, "publication_freeze is unreadable (SQLSTATE 42P01)")
	})
	t.Run("duplicate row", func(t *testing.T) {
		p, reg := setup(t)
		freeze(p)
		p.exec(`ALTER TABLE publication_freeze DROP CONSTRAINT publication_freeze_pkey; ALTER TABLE publication_freeze DISABLE TRIGGER publication_freeze_rows;
 INSERT INTO publication_freeze SELECT * FROM publication_freeze; ALTER TABLE publication_freeze ENABLE ALWAYS TRIGGER publication_freeze_rows`)
		refuses(t, p, reg, "publication freeze unproven (SQLSTATE 55000)")
	})
	t.Run("NULL field", func(t *testing.T) {
		p, reg := setup(t)
		freeze(p)
		p.exec(`ALTER TABLE publication_freeze DROP CONSTRAINT publication_freeze_check; ALTER TABLE publication_freeze DISABLE TRIGGER publication_freeze_rows;
 UPDATE publication_freeze SET current_etag=NULL; ALTER TABLE publication_freeze ENABLE ALWAYS TRIGGER publication_freeze_rows`)
		refuses(t, p, reg, "publication freeze unproven (SQLSTATE 55000)")
	})
	t.Run("ETag mismatch", func(t *testing.T) {
		p, reg := setup(t)
		freeze(p)
		reg.ETag = strings.Repeat("0", 32)
		wantKEV3Err(t, "lock", lock(p, reg), "the freeze names generation")
		_, err := keV3RetireJudge(p.ctx, reg, []string{"managed/k/a.mp4"})
		wantKEV3Err(t, "judge", err, "the freeze names generation")
	})
	t.Run("pin mismatch", func(t *testing.T) {
		p, reg := setup(t)
		freeze(p)
		p.exec(`ALTER TABLE gss_public_generation_pin DISABLE TRIGGER gss_public_generation_pin_frozen;
 UPDATE gss_public_generation_pin SET generation=repeat('f',32); ALTER TABLE gss_public_generation_pin ENABLE ALWAYS TRIGGER gss_public_generation_pin_frozen`)
		// The function refuses a pin that is not the frozen generation before it returns a tuple, so this is its
		// curated refusal, not the generation-mismatch text below it.
		refuses(t, p, reg, "publication freeze unproven (SQLSTATE 55000)")
	})
	t.Run("clear before any attempt", func(t *testing.T) {
		p, _ := setup(t)
		freeze(p)
		_, err := p.conn.Exec(p.ctx, `UPDATE publication_freeze SET frozen=false, frozen_at=NULL, current_etag=NULL, generation=NULL`)
		okKEV3(t, "clear", err)
	})
}

func mustPin(p *keV3P2) (pin string) {
	p.t.Helper()
	okKEV3(p.t, "pin", p.conn.QueryRow(p.ctx, `SELECT generation FROM gss_public_generation_pin WHERE singleton`).Scan(&pin))
	return pin
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// TestKEV3Phase2bKRulesPostgres: each K source's rule at record (keV3Refusals) and at retire (keV3RetireRefusal), and
// the K deleter's refusal of a survivor or cover key with a retire attempt.
func TestKEV3Phase2bKRulesPostgres(t *testing.T) {
	p := newKEV3P2(t)
	keV3FreezePin(p.exec)
	a := keV3Custody{Key: "managed/k/a.mp4", Size: 10, ETag: strings.Repeat("a", 32)}
	moved := p.clip("managed/k/k-raw.mp4", 6)
	p.reservation(moved.key, "stoarama", keV3Endpoint, moved.key)
	m := keV3Custody{Key: moved.key, Size: 10, ETag: moved.etag}
	judge := func(member keV3Custody, rows []keV3KRow, served map[string]bool, classes ...keV3Class) string {
		t.Helper()
		why, err := keV3Refusals(p.ctx, p.conn, []keV3Custody{member}, map[string][]keV3KRow{member.Key: rows}, served, classes, keV3Endpoint)
		okKEV3(t, "judge", err)
		return why[member.Key]
	}
	row := func(source, etag string) []keV3KRow {
		return []keV3KRow{{Key: a.Key, ETag: etag, Source: source, Size: 10}}
	}
	for _, c := range []struct {
		name    string
		member  keV3Custody
		rows    []keV3KRow
		served  map[string]bool
		classes []keV3Class
		want    string
	}{
		{"served without the class", a, row("served", ""), nil, nil, "in_k:served"},
		{"served under not_live_served", a, row("served", ""), nil, []keV3Class{keV3NotLiveServed}, ""},
		{"rollback under not_live_served", a, row("rollback", ""), nil, []keV3Class{keV3NotLiveServed}, ""},
		{"ke-serve under not_live_served", a, row("ke-serve", ""), nil, []keV3Class{keV3NotLiveServed}, ""},
		{"pinned generation", a, row("served", ""), map[string]bool{a.Key: true}, []keV3Class{keV3NotLiveServed}, keV3ServedPinned},
		{"ke_raw without a transfer", a, row("ke_raw", ""), nil, []keV3Class{keV3Transfer}, "in_k:ke_raw"},
		{"ke_raw moved by v3_transfer", m, []keV3KRow{{Key: m.Key, Source: "ke_raw"}}, nil, []keV3Class{keV3Transfer}, ""},
		{"ke_raw without the class", m, []keV3KRow{{Key: m.Key, Source: "ke_raw"}}, nil, nil, "in_k:ke_raw"},
		{"ke-sole-copy of exactly that object", a, row("ke-sole-copy", `"`+a.ETag+`"`), nil, nil, ""},
		{"ke-sole-copy of other bytes", a, row("ke-sole-copy", strings.Repeat("b", 32)), nil, nil, "in_k:ke-sole-copy"},
		{"ke-cover of exactly that object", a, row("ke-cover", a.ETag), nil, nil, ""},
		{"ke-cover of another size", a, []keV3KRow{{Key: a.Key, ETag: a.ETag, Source: "ke-cover", Size: 11}}, nil, nil, "in_k:ke-cover"},
		{"a source without a rule", a, row("mystery", a.ETag), nil, []keV3Class{keV3NotLiveServed, keV3Transfer}, "in_k:mystery"},
		{"two rows, one held", a, append(row("ke-cover", a.ETag), row("served", "")...), nil, nil, "in_k:served"},
	} {
		if got := judge(c.member, c.rows, c.served, c.classes...); got != c.want {
			t.Errorf("%s: refusal %q, want %q", c.name, got, c.want)
		}
	}
	// Retire: served rows are superseded (the pinned set is skipped per key), ke_raw only for a live transfer.
	if why := keV3RetireRefusal(a, []string{"managed/"}, map[string][]keV3KRow{a.Key: row("served", "")}, nil, &rules{}, newKEV3Skip()); why != "" {
		t.Fatalf("retire served row: %q", why)
	}
	if why := keV3RetireRefusal(a, []string{"managed/"}, map[string][]keV3KRow{a.Key: row("ke_raw", "")}, nil, &rules{}, newKEV3Skip()); why != "k_roster:ke_raw" {
		t.Fatalf("retire ke_raw row: %q", why)
	}
	skip := newKEV3Skip()
	skip.transferred[a.Key] = true
	if why := keV3RetireRefusal(a, []string{"managed/"}, map[string][]keV3KRow{a.Key: row("ke_raw", "")}, nil, &rules{}, skip); why != "" {
		t.Fatalf("retire moved ke_raw row: %q", why)
	}
	if why := keV3RetireRefusal(a, []string{"other/"}, nil, nil, &rules{}, skip); why != "outside_allowed_prefix" {
		t.Fatalf("retire prefix: %q", why)
	}

	// The K deleter: a survivor or cover key with a retire attempt refuses, at its HEADs and inside the wire.
	keV3PGEnv(t, p.cfg)
	cover := p.clip("managed/k/cover.mp4", 7)
	okKEV3(t, "record", p.record([]keV3Member{cover}))
	refs := []string{"managed/k/a.mp4", cover.key}
	inWire := func() error {
		return pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			return keV3RefsNotRetired(p.ctx, tx, "stoarama", refs)
		})
	}
	if key, err := keV3RetiredRef(p.ctx, refs); err != nil || key != "" {
		t.Fatalf("no attempt yet: %q %v", key, err)
	}
	okKEV3(t, "wire before attempt", inWire())
	okKEV3(t, "attempt", keV3TestAttempts(p.ctx, p.conn, []string{cover.key}, "run-kdel-1"))
	if key, err := keV3RetiredRef(p.ctx, refs); err != nil || key != cover.key {
		t.Fatalf("retired cover not named: %q %v", key, err)
	}
	wantKEV3Err(t, "wire after attempt", inWire(), "survivor or cover "+cover.key+" has a KE V3 retire attempt")
	// A ref whose key lock another session holds refuses rather than waits.
	peer, err := pgx.ConnectConfig(p.ctx, p.cfg.Copy())
	okKEV3(t, "peer", err)
	defer peer.Close(context.Background())
	_, err = peer.Exec(p.ctx, `SELECT pg_advisory_lock(nas_stitch_r2_hold_lock('stoarama','managed/k/a.mp4'))`)
	okKEV3(t, "peer lock", err)
	refs = []string{"managed/k/a.mp4"}
	wantKEV3Err(t, "busy ref", inWire(), "key lock is busy")
	if key, err := keV3RetiredRef(p.ctx, nil); err != nil || key != "" {
		t.Fatal("no refs must be a no-op")
	}
}

// TestKEV3Phase2bWireSkipsPostgres: the generic wire (nil skips) keeps every hold; the typed V3 basis passes over a
// (set, key) pair only for a key whose class releases that set, and r2_owner_keep_held only through the explicit
// prefix check.
func TestKEV3Phase2bWireSkipsPostgres(t *testing.T) {
	p := newKEV3P2(t)
	page := p.clip("managed/k/w-page.mp4", 6)
	p.pageLink(page.key)
	res := p.clip("managed/k/w-res.mp4", 7)
	p.reservation(res.key, "stoarama", keV3Endpoint, res.key)
	prefix := p.clip("joined/ke-no-clock-e5-20261130/w.mp4", 8)
	fence := func(keys []string, skip keV3Skip, skips bool) error {
		return pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			var judge wireSkips
			if skips {
				judge = func(context.Context, pgx.Tx) (keV3Skip, error) { return skip, nil }
			}
			return r2PruneCheckWireFence(p.ctx, tx, "stoarama", keV3Endpoint, time.Now(), keys, judge)
		})
	}
	okKEV3(t, "unheld key", fence([]string{"managed/k/a.mp4"}, keV3Skip{}, false))
	wantKEV3Err(t, "generic page link", fence([]string{page.key}, keV3Skip{}, false), "live page_link hold")
	wantKEV3Err(t, "generic survivor", fence([]string{res.key}, keV3Skip{}, false), "live survivor protection")
	wantKEV3Err(t, "generic owner prefix", fence([]string{prefix.key}, keV3Skip{}, false), "live owner keep")
	skip := newKEV3Skip()
	skip.pageLink[page.key], skip.transferred[res.key], skip.ownerKeepPrefix[prefix.key] = true, true, true
	okKEV3(t, "typed skips", fence([]string{page.key, res.key, prefix.key}, skip, true))
	// A skip names one (set, key) pair: another key's skip releases nothing, and a skip of one set never another.
	other := newKEV3Skip()
	other.pageLink["managed/k/a.mp4"] = true
	wantKEV3Err(t, "another key's skip", fence([]string{page.key}, other, true), "live page_link hold")
	wrongSet := newKEV3Skip()
	wrongSet.pageLink[res.key] = true
	wantKEV3Err(t, "another set's skip", fence([]string{res.key}, wrongSet, true), "live survivor protection")
	// The prefix skip still needs ke_v3_owner_keep_prefix_ok: a key a second owner prefix also holds stays.
	p.exec(`INSERT INTO r2_owner_keep_prefixes(bucket,prefix,decision) VALUES ('stoarama','joined/','test: a wider owner keep')`)
	wantKEV3Err(t, "two prefixes", fence([]string{prefix.key}, skip, true), "live owner keep (prefix, recovery, repair or writer)")
	// Review K2: the wire's live judge releases page_link only for a not_live_served waiver OF page_link. A key whose
	// only waiver is not_live_served of a delivery source hold, given a page link after record, stays held at the wire.
	held := p.clip("managed/k/w-delivery-source.mp4", 9)
	p.exec(`INSERT INTO delivery_nas_source_holds(clip_id) SELECT id FROM recording_clips WHERE object_key=$1`, held.key)
	keV3FreezePin(p.exec)
	okKEV3(t, "record under not_live_served", p.record([]keV3Member{held}, keV3NotLiveServed))
	if got := p.waivers(held.key); got != "not_live_served clip_delivery_hold 0 88e288c9" {
		t.Fatalf("delivery-source waivers %q", got)
	}
	p.pageLink(held.key)
	live := func(key string) error {
		return pgx.BeginTxFunc(p.ctx, p.conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			return r2PruneCheckWireFence(p.ctx, tx, "stoarama", keV3Endpoint, time.Now(), []string{key},
				keV3LiveSkips([]string{key}, keV3FreezeHeld))
		})
	}
	wantKEV3Err(t, "page link after a non-page_link waiver", live(held.key), "live page_link hold")
	// liveHoldSkip: without skips, only the two non-hold export rows per key, as before 0337.
	sets, keys := liveHoldSkip([]string{"x", "y"}, keV3Skip{})
	if strings.Join(sets, ",") != "page_exempt,owner_keep_scope,page_exempt,owner_keep_scope" || strings.Join(keys, ",") != "x,x,y,y" {
		t.Fatalf("generic live hold skips %v %v", sets, keys)
	}
}

// TestKEV3PathMappingSerializesWithTheWirePostgres (review5-codex 1): a recording created, removed or renamed changes
// what a managed path resolves to (owner_keep_stream, no_live_window). While a wire holds the R2 protection epoch row
// FOR SHARE, as wire_protection.go does from final judgment through the send, each such change refuses; after it, the
// change commits and versions the epoch. A column the resolver doesn't read leaves the epoch alone.
func TestKEV3PathMappingSerializesWithTheWirePostgres(t *testing.T) {
	p := newKEV3P2(t)
	epoch := func() int64 { return p.id(`SELECT epoch FROM r2_inverse_ke_epoch`) }
	wire, err := pgx.ConnectConfig(p.ctx, p.cfg)
	okKEV3(t, "wire connection", err)
	defer wire.Close(context.Background())
	tx, err := wire.Begin(p.ctx)
	okKEV3(t, "wire begin", err)
	_, err = tx.Exec(p.ctx, `SELECT 1 FROM r2_inverse_ke_epoch FOR SHARE NOWAIT`)
	okKEV3(t, "wire epoch", err)
	const rename = `UPDATE recordings SET folder_name = 'moved-folder' WHERE id = 70`
	for name, q := range map[string]string{
		"rename": rename,
		"create": `INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,stream_id,cron_expr,folder_name)
 VALUES (171,1,1,'r171','u',7,'* * * * *','new-folder')`,
		"remove": `DELETE FROM recordings WHERE id = 171`,
	} {
		_, err := p.conn.Exec(p.ctx, q)
		wantKEV3Err(t, name+" during a wire", err, "could not obtain lock")
	}
	okKEV3(t, "wire end", tx.Rollback(p.ctx))
	before := epoch()
	_, err = p.conn.Exec(p.ctx, rename) // a real session: p.exec runs as replica, where 0212's epoch triggers don't fire
	okKEV3(t, "rename after the wire", err)
	if after := epoch(); after != before+1 {
		t.Fatalf("a folder rename left the epoch at %d (was %d)", after, before)
	}
	_, err = p.conn.Exec(p.ctx, `UPDATE recordings SET name = 'renamed' WHERE id = 70`)
	okKEV3(t, "display-name edit", err)
	if after := epoch(); after != before+1 {
		t.Fatalf("a display-name edit moved the epoch to %d", after)
	}
}
