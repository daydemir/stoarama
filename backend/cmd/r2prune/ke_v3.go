package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// KE V3 custody (migration 0333, name_size proof 0341): the append-only evidence that a keep-everything object has an
// exact copy on Durham's V3. Two proofs exist (keV3Proof): 0333's v3verify --md5 receipt (V3 MD5 = the single-part R2
// ETag) and 0341's name_size receipt (the exact NFD name and size, no content read: "we dont need checksum v3
// verification just file name + size exact match", Deniz, Dec 6). Both share the one-send-per-key attempt and exact-404
// readback rows around retire --basis v3-custody. Files: ke_v3_inputs.go (gate, copier ledgers), ke_v3_record.go
// (ke-v3-record, ke-v3-reconcile), ke_v3_wire.go (the retire store).

// keV3VolumeUUID is Durham's V3 volume, the only custody target; 0333 checks the same constant.
const keV3VolumeUUID = "1AB69FCC-F409-3CC0-9215-B7AC35609F21"

// keV3Proof is a custody receipt's proof kind (0341's proof_kind): how much of a V3 leaf it vouches for. md5 is 0333's
// historic proof (V3 MD5 = the single-part R2 ETag, from a content read); name_size is Deniz's, Dec 6: "we dont need
// checksum v3 verification just file name + size exact match". The parser is the same v5 stat-v3 reader either way;
// only what it demands of a line, and what the receipt may be used for, differs.
type keV3Proof int

const (
	keV3ProofMD5      keV3Proof = iota
	keV3ProofNameSize           // stat-v3 only, no digest read, the exact NFD name and size on V3
)

var keV3ProofNames = [...]string{"md5", "name_size"}

func (p keV3Proof) String() string { return keV3ProofNames[p] }

// keV3BatchSize bounds one v3-custody wire batch: its exact HEADs, two refusal passes and the DELETE all run inside
// the guard's wireDeleteTimeout. With concurrent HEADs (keV3HeadConcurrency), 250 HEADs complete in ~1-2 s.
const keV3BatchSize = 250

// keV3GateMaxAge is the oldest a retire gate may be, at the start and at every batch: the V3 bytes were proven
// within it.
const keV3GateMaxAge = 24 * time.Hour

var (
	keV3Hex64 = regexp.MustCompile(`^[a-f0-9]{64}$`)
	keV3ETag  = regexp.MustCompile(`^[a-f0-9]{32}$`)
	keV3Gen   = regexp.MustCompile(`^[a-f0-9]{32}$`)
	keV3RunID = regexp.MustCompile(`^[A-Za-z0-9._:-]{8,128}$`)
)

// keV3Custody is one sealed member: the exact R2 object, its V3 path as listed (NFD bytes), and the catalog identity
// (stream and local days) it was recorded under, which the wire re-checks live.
type keV3Custody struct {
	Key               string
	Size              int64
	ETag              string
	NFD               []byte
	SHA256            string // V3's SHA256 of the same read, from a stat-v3 MD5 walk; empty under an older walker
	Stream            int64
	FirstDay, LastDay string
}

type keV3Receipt struct {
	Proof                                                                   keV3Proof
	EndpointSHA, KEManifestSHA, ManifestSHA, WalkSHA, WalkerSHA, ReceiptSHA string
	VerifiedAt                                                              time.Time
	StatReceiptSHA, StatWalkSHA                                             string // the stat receipt it was judged under
	StatVerifiedAt                                                          time.Time
	Members                                                                 []keV3Custody
	Classes                                                                 keV3Classes
}

// keV3Class is one waiver class (ke_v3_waiver_class, 0334/0337). Each waives exactly its own reasons, re-judged live by
// its own predicate (phase2b-design-v3.7 §Typed classes).
type keV3Class int

const (
	keV3NASTerminal         keV3Class = iota // day_unit, by each unit's terminal evidence (2a)
	keV3NotLiveServed                        // GSS source, delivery and served-copy reasons and page_link, outside the pinned generation
	keV3OwnerKeepPrefix                      // owner_keep_prefix, for the ke-no-clock prefix only
	keV3Transfer                             // survivor_reservation and the ke_raw K row: the reservation's custody moves to V3
	keV3TwinKEReceipt                        // raw and raw_name_size ke_receipt rows of the transferred reservation
	keV3RetiredPlanRef                       // plan_manifest and cleanup_item, while every plan of the key is retired and resolved (v3.8)
	keV3KECoverTransfer                      // ke_survivor and stitched ke_receipt: the NAS cover's custody moves to V3 (v3.8)
	keV3NoCatalogIdentity                    // no_identity and its identity_changed: zero catalog rows, no path hold (v3.8)
	keV3MultiStreamIdentity                  // identity_changed of a multi-stream key, every source tuple sealed and checked live (v3.8)
	keV3NoLiveWindow                         // the four window-row reasons of a key none of whose streams has a window or is in the frozen pin's Best-14 load
	keV3ClassCount
)

var keV3ClassNames = [keV3ClassCount]string{"nas_terminal", "not_live_served", "owner_keep_prefix", "v3_transfer", "twin_ke_receipt",
	"retired_plan_ref", "ke_cover_transfer", "no_catalog_identity", "multi_stream_identity",
	"no_live_window"}

func (c keV3Class) String() string { return keV3ClassNames[c] }

// keV3Classes is a record's waiver classes, distinct and in declaration order.
type keV3Classes []keV3Class

// parseKEV3Classes is the --supersede flag: empty for none, or class[,class...] with each class named once.
func parseKEV3Classes(list string) (keV3Classes, error) {
	if list == "" {
		return nil, nil
	}
	var seen [keV3ClassCount]bool
	for _, name := range strings.Split(list, ",") {
		c := keV3Class(slices.Index(keV3ClassNames[:], name))
		if c < 0 {
			return nil, fmt.Errorf("--supersede %q: classes are %s", name, strings.Join(keV3ClassNames[:], ", "))
		}
		if seen[c] {
			return nil, fmt.Errorf("--supersede names %s twice", name)
		}
		seen[c] = true
	}
	var out keV3Classes
	for c := keV3Class(0); c < keV3ClassCount; c++ {
		if seen[c] {
			out = append(out, c)
		}
	}
	return out, nil
}

func (cs keV3Classes) has(c keV3Class) bool { return slices.Contains(cs, c) }

// sql is the ke_v3_waiver_class[] argument (never NULL).
func (cs keV3Classes) sql() []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.String()
	}
	return out
}

func (cs keV3Classes) String() string { return strings.Join(cs.sql(), ",") }

// keV3MembersSHA is the seal 0333's ke_v3_receipt_sealed recomputes: key, size, ETag and NFD path hex per line,
// sorted bytewise by key.
func keV3MembersSHA(members []keV3Custody) string {
	sorted := append([]keV3Custody(nil), members...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare([]byte(sorted[i].Key), []byte(sorted[j].Key)) < 0 })
	h := sha256.New()
	for _, m := range sorted {
		fmt.Fprintf(h, "%s\t%d\t%s\t%s\n", m.Key, m.Size, m.ETag, hex.EncodeToString(m.NFD))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// recordKEV3Receipt seals one receipt and its members inside tx.
func recordKEV3Receipt(ctx context.Context, tx pgx.Tx, rec keV3Receipt) error {
	var total int64
	for _, m := range rec.Members {
		total += m.Size
	}
	return insertKEV3Receipt(ctx, tx, rec, int64(len(rec.Members)), total, keV3MembersSHA(rec.Members))
}

// keV3RecordSQL writes the receipt, every member (a member without catalog identity with NULL stream and days), every
// waiver its classes' candidates name for the members (ke_v3_class_candidates), under v3_transfer each member's custody
// transfer, under ke_cover_transfer a cover transfer for every NAS survivor row and stitched receipt of the key, and
// under multi_stream_identity every catalog source tuple of the key, all in one statement: 0333/0334/0337 seal the
// receipt's members and waivers after it, and a waiver, transfer or sealed tuple is born only with its custody row's
// statement, so no later statement can add one. A member with any reason left unwaived is refused by the custody
// admission, and the whole statement with it.
const keV3RecordSQL = `WITH m AS MATERIALIZED (SELECT u.k, u.sz, u.e, u.p, u.s, u.f::date f, u.l::date l
  FROM unnest($11::text[],$12::bigint[],$13::text[],$14::bytea[],$15::bigint[],$16::text[],$17::text[]) u(k,sz,e,p,s,f,l)),
 ev AS MATERIALIZED (SELECT e.*, ke_v3_waiver_line(e.k, e.class, e.reason, e.source_id, e.attempt, e.kind, e.evidence_sha256) line
  FROM ke_v3_class_candidates($18::ke_v3_waiver_class[], ARRAY(SELECT k FROM m ORDER BY k), ARRAY(SELECT s FROM m ORDER BY k),
   ARRAY(SELECT f FROM m ORDER BY k), ARRAY(SELECT l FROM m ORDER BY k), ARRAY(SELECT sz FROM m ORDER BY k),
   ARRAY(SELECT e FROM m ORDER BY k), $1) e),
 r AS (INSERT INTO ke_v3_receipts(bucket,endpoint_sha256,volume_uuid,mount,fs_type,ke_manifest_sha256,manifest_sha256,
   walk_sha256,walker_sha256,receipt_sha256,keys,bytes,members_sha256,verified_at,stat_receipt_sha256,stat_walk_sha256,
   stat_verified_at,waivers,waivers_sha256,proof_kind)
  SELECT 'stoarama',$1,'` + keV3VolumeUUID + `','/Volumes/V3','hfs',$2,$3,$4,$5,$6,$7,$8,$9,$10,$19,$20,$21,(SELECT count(*) FROM ev),
   encode(sha256(convert_to(coalesce((SELECT string_agg(line, '' ORDER BY k COLLATE "C", reason, source_id) FROM ev), ''), 'UTF8')), 'hex'),$22
  RETURNING id),
 c AS (INSERT INTO ke_v3_custody(receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,first_day,last_day)
  SELECT r.id, m.k, m.sz, m.e, m.p, m.s, m.f, m.l FROM r, m RETURNING id, object_key),
 w AS (INSERT INTO ke_v3_waivers(custody_id,class,reason,source_id,attempt,kind,evidence_sha256,ruling_sha256)
  SELECT c.id, ev.class, ev.reason, ev.source_id, ev.attempt, ev.kind, ev.evidence_sha256, ke_v3_class_ruling(ev.class, ev.kind)
  FROM ev JOIN c ON c.object_key = ev.k RETURNING 1),
 t AS (INSERT INTO ke_v3_survivor_transfers(predecessor_id,custody_id,receipt_id)
  SELECT ke_v3_predecessor(m.k, m.sz, m.e, $1, m.s, m.f, m.l), c.id, r.id FROM m JOIN c ON c.object_key = m.k CROSS JOIN r
  WHERE EXISTS(SELECT 1 FROM ev WHERE ev.k = m.k AND ev.class::text = 'v3_transfer') RETURNING 1),
 ct AS (INSERT INTO ke_v3_cover_transfers(survivor_load_id,survivor_output_id,survivor_clip_id,receipt_id,custody_id)
  SELECT p.lo, p.oo, p.cl, p.rx, c.id FROM c CROSS JOIN LATERAL (
   SELECT s.load_id, s.output_id, s.clip_id, NULL::bigint FROM nas_cleanup_ke_survivors s WHERE s.object_key = c.object_key
   UNION ALL SELECT NULL, NULL, NULL, x.id FROM nas_cleanup_ke_receipts x WHERE x.object_key = c.object_key AND ke_v3_stitched(x)) p(lo, oo, cl, rx)
  WHERE EXISTS(SELECT 1 FROM ev WHERE ev.k = c.object_key AND ev.class::text = 'ke_cover_transfer') RETURNING 1),
 ci AS (INSERT INTO ke_v3_custody_identities(custody_id,tuple)
  SELECT c.id, t.tuple FROM c CROSS JOIN LATERAL jsonb_array_elements(ke_v3_catalog_tuples(c.object_key)) t(tuple)
  WHERE EXISTS(SELECT 1 FROM ev WHERE ev.k = c.object_key AND ev.class::text = 'multi_stream_identity') RETURNING 1)
 SELECT (SELECT count(*) FROM w), (SELECT count(*) FROM t), (SELECT count(*) FROM ct), (SELECT count(*) FROM ci)`

// insertKEV3Receipt runs keV3RecordSQL with the declared member count, bytes and seal.
func insertKEV3Receipt(ctx context.Context, tx pgx.Tx, rec keV3Receipt, keys, total int64, seal string) error {
	_, err := tx.Exec(ctx, keV3RecordSQL, keV3RecordArgs(rec, keys, total, seal)...)
	return err
}

// keV3RecordArgs are keV3RecordSQL's parameters.
func keV3RecordArgs(rec keV3Receipt, keys, total int64, seal string) []any {
	n := len(rec.Members)
	k, sz, e, p := make([]string, n), make([]int64, n), make([]string, n), make([][]byte, n)
	for i, m := range rec.Members {
		k[i], sz[i], e[i], p[i] = m.Key, m.Size, m.ETag, m.NFD
	}
	id := keV3Identities(rec.Members) // keys, streams, firsts, lasts, sizes: NULL identity where the catalog has none
	return []any{rec.EndpointSHA, rec.KEManifestSHA, rec.ManifestSHA, rec.WalkSHA, rec.WalkerSHA, rec.ReceiptSHA, keys, total,
		seal, rec.VerifiedAt, k, sz, e, p, id[1], id[2], id[3], rec.Classes.sql(), rec.StatReceiptSHA, rec.StatWalkSHA,
		rec.StatVerifiedAt, rec.Proof.String()}
}

// keV3Attempts commits this run's one attempt per key, all or none, bound to the custody MD5 receipt and the stat
// receipt (J5). A key attempted before, by any run, refuses the whole batch (UNIQUE custody_id): a key is never sent twice.
func keV3Attempts(ctx context.Context, conn *pgx.Conn, keys []string, run, list, gate, stat string) error {
	return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO ke_v3_retire_attempts(custody_id,run_id,list_sha256,gate_receipt_sha256,stat_receipt_sha256)
 SELECT c.id,$2,$3,$4,$5 FROM ke_v3_custody c WHERE c.object_key=ANY($1::text[]) ORDER BY c.id`, keys, run, list, gate, stat)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(keys)) {
			return wireBlocked{msg: fmt.Sprintf("attempt rows %d for %d keys: a key has no V3 custody", tag.RowsAffected(), len(keys))}
		}
		return nil
	})
}

// keV3Exec is a connection or a transaction.
type keV3Exec interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

// keV3Absent records the exact-404 readback of each key's attempt by run, only when its custody was recorded on
// endpoint (the endpoint the 404 came from). Any key that does not match exactly refuses all of them.
func keV3Absent(ctx context.Context, q keV3Exec, keys, runs []string, endpoint string) error {
	tag, err := q.Exec(ctx, `INSERT INTO ke_v3_retire_absent(attempt_id,head_status)
 SELECT a.id,404 FROM unnest($1::text[],$2::text[]) u(k,r) JOIN ke_v3_custody c ON c.object_key=u.k
 JOIN ke_v3_receipts x ON x.id=c.receipt_id AND x.endpoint_sha256=$3 JOIN ke_v3_retire_attempts a ON a.custody_id=c.id AND a.run_id=u.r`,
		keys, runs, endpoint)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(keys)) {
		return wireBlocked{msg: fmt.Sprintf("absent rows %d for %d keys", tag.RowsAffected(), len(keys))}
	}
	return nil
}

// keV3Attempt is one attempted key no readback has yet proven absent, and the endpoint its custody was recorded on.
type keV3Attempt struct {
	Key, Run, At, Endpoint string
}

func (a keV3Attempt) line() string { return a.Key + "\t" + a.Run + "\t" + a.At }

// keV3Unresolved lists every key some run attempted that no readback has yet proven absent. Each stays held: no run
// sends it again; only ke-v3-reconcile's exact-404 HEAD resolves it.
func keV3Unresolved(ctx context.Context, q keV3Querier) ([]keV3Attempt, error) {
	rows, err := q.Query(ctx, `SELECT c.object_key, a.run_id, to_char(a.attempted_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS"Z"'),
 x.endpoint_sha256 FROM ke_v3_retire_attempts a JOIN ke_v3_custody c ON c.id = a.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id
 WHERE NOT EXISTS(SELECT 1 FROM ke_v3_retire_absent r WHERE r.attempt_id = a.id) ORDER BY c.object_key COLLATE "C"`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (keV3Attempt, error) {
		var a keV3Attempt
		return a, r.Scan(&a.Key, &a.Run, &a.At, &a.Endpoint)
	})
}

func keV3AttemptLines(attempts []keV3Attempt) string {
	lines := make([]string, len(attempts))
	for i, a := range attempts {
		lines[i] = a.line()
	}
	return keV3Lines(lines)
}

// keV3WriteUnresolved publishes the exact unresolved-attempt list (an empty file when there is none), for the NAS
// owner's hold: before a retire run and again after it. It returns how many there are.
func keV3WriteUnresolved(ctx context.Context, path string) (int, error) {
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return 0, errors.New("KE V3 unresolved list: database unavailable")
	}
	defer conn.Close(context.Background())
	attempts, err := keV3Unresolved(ctx, conn)
	if err != nil {
		return 0, err
	}
	fmt.Fprintf(os.Stderr, "KE V3 unresolved attempts: %d (%s)\n", len(attempts), path)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	return len(attempts), os.WriteFile(path, []byte(keV3AttemptLines(attempts)), 0o444)
}

// keV3UnresolvedRefusal: a v3-custody run starts only when every earlier attempt is resolved (absent by HEAD).
func keV3UnresolvedRefusal(n int) error {
	if n == 0 {
		return nil
	}
	return fmt.Errorf("%d earlier KE V3 attempts are unresolved: run ke-v3-reconcile before a new run; nothing is sent", n)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
