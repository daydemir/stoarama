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
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// KE V3 custody (migration 0333): the append-only evidence that a keep-everything object has an exact copy on
// Durham's V3 (a v3verify --md5 receipt: V3 MD5 = the single-part R2 ETag), and the one-send-per-key attempt and
// exact-404 readback rows around retire --basis v3-custody. Files: ke_v3_inputs.go (gate, copier ledgers),
// ke_v3_record.go (ke-v3-record, ke-v3-reconcile), ke_v3_wire.go (the retire store).

// keV3VolumeUUID is Durham's V3 volume, the only custody target; 0333 checks the same constant.
const keV3VolumeUUID = "1AB69FCC-F409-3CC0-9215-B7AC35609F21"

// keV3BatchSize bounds one v3-custody wire batch: its exact HEADs, two refusal passes and the DELETE all run inside
// the guard's wireDeleteTimeout.
const keV3BatchSize = 100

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
	Stream            int64
	FirstDay, LastDay string
}

type keV3Receipt struct {
	EndpointSHA, KEManifestSHA, ManifestSHA, WalkSHA, WalkerSHA, ReceiptSHA string
	VerifiedAt                                                              time.Time
	Members                                                                 []keV3Custody
	Supersede                                                               keV3Supersede
}

// keV3Supersede is the waiver class a record applies (0334): none (phase 1), or nas_terminal, which waives each
// member's day_unit reasons whose units pass ke_v3_nas_terminal_evidence.
type keV3Supersede int

const (
	keV3SupersedeNone keV3Supersede = iota
	keV3SupersedeNASTerminal
)

// parseKEV3Supersede is the --supersede flag: empty for none, or exactly nas_terminal.
func parseKEV3Supersede(name string) (keV3Supersede, error) {
	switch name {
	case "":
		return keV3SupersedeNone, nil
	case "nas_terminal":
		return keV3SupersedeNASTerminal, nil
	}
	return keV3SupersedeNone, fmt.Errorf("--supersede %q: the only class is nas_terminal", name)
}

// class is the SQL ke_v3_waiver_class, or NULL for none.
func (s keV3Supersede) class() *string {
	if s == keV3SupersedeNone {
		return nil
	}
	c := "nas_terminal"
	return &c
}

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

// keV3RecordSQL writes the receipt, every member and, under a supersede class, a waiver for each (member, day unit)
// whose evidence passes, all in one statement: 0333/0334 seal the receipt's members and waivers after it (and a
// waiver is born only with its custody row's statement), so no later statement can add either. A member with any
// day-unit reason left unwaived is refused by the custody admission, and the whole statement with it.
const keV3RecordSQL = `WITH m AS MATERIALIZED (SELECT u.k, u.sz, u.e, u.p, u.s, u.f::date f, u.l::date l
  FROM unnest($11::text[],$12::bigint[],$13::text[],$14::bytea[],$15::bigint[],$16::text[],$17::text[]) u(k,sz,e,p,s,f,l)),
 mw AS MATERIALIZED (SELECT * FROM m WHERE $18::ke_v3_waiver_class IS NOT NULL),
 ev AS MATERIALIZED (SELECT e.k, e.unit_id, e.kind, e.evidence_sha256,
   ke_v3_waiver_line(e.k, $18::ke_v3_waiver_class, 'day_unit', e.unit_id, 1, e.kind, e.evidence_sha256) line
  FROM ke_v3_nas_terminal_evidence(ARRAY(SELECT k FROM mw ORDER BY k), ARRAY(SELECT s FROM mw ORDER BY k),
   ARRAY(SELECT f FROM mw ORDER BY k), ARRAY(SELECT l FROM mw ORDER BY k), ARRAY(SELECT sz FROM mw ORDER BY k)) e
  WHERE e.cause IS NULL),
 r AS (INSERT INTO ke_v3_receipts(bucket,endpoint_sha256,volume_uuid,mount,fs_type,ke_manifest_sha256,manifest_sha256,
   walk_sha256,walker_sha256,receipt_sha256,keys,bytes,members_sha256,verified_at,waivers,waivers_sha256)
  SELECT 'stoarama',$1,'` + keV3VolumeUUID + `','/Volumes/V3','hfs',$2,$3,$4,$5,$6,$7,$8,$9,$10,(SELECT count(*) FROM ev),
   encode(sha256(convert_to(coalesce((SELECT string_agg(line, '' ORDER BY k COLLATE "C", unit_id) FROM ev), ''), 'UTF8')), 'hex')
  RETURNING id),
 c AS (INSERT INTO ke_v3_custody(receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,first_day,last_day)
  SELECT r.id, m.k, m.sz, m.e, m.p, m.s, m.f, m.l FROM r, m RETURNING id, object_key),
 w AS (INSERT INTO ke_v3_waivers(custody_id,class,reason,source_id,attempt,kind,evidence_sha256)
  SELECT c.id, $18::ke_v3_waiver_class, 'day_unit', ev.unit_id, 1, ev.kind, ev.evidence_sha256 FROM ev JOIN c ON c.object_key = ev.k
  RETURNING 1)
 SELECT count(*) FROM w`

// insertKEV3Receipt runs keV3RecordSQL with the declared member count, bytes and seal.
func insertKEV3Receipt(ctx context.Context, tx pgx.Tx, rec keV3Receipt, keys, total int64, seal string) error {
	_, err := tx.Exec(ctx, keV3RecordSQL, keV3RecordArgs(rec, keys, total, seal)...)
	return err
}

// keV3RecordArgs are keV3RecordSQL's parameters.
func keV3RecordArgs(rec keV3Receipt, keys, total int64, seal string) []any {
	n := len(rec.Members)
	k, sz, e, p, s, f, l := make([]string, n), make([]int64, n), make([]string, n), make([][]byte, n), make([]int64, n),
		make([]string, n), make([]string, n)
	for i, m := range rec.Members {
		k[i], sz[i], e[i], p[i], s[i], f[i], l[i] = m.Key, m.Size, m.ETag, m.NFD, m.Stream, m.FirstDay, m.LastDay
	}
	return []any{rec.EndpointSHA, rec.KEManifestSHA, rec.ManifestSHA, rec.WalkSHA, rec.WalkerSHA, rec.ReceiptSHA, keys, total,
		seal, rec.VerifiedAt, k, sz, e, p, s, f, l, rec.Supersede.class()}
}

// keV3Attempts commits this run's one attempt per key, all or none. A key attempted before, by any run, refuses the
// whole batch (UNIQUE custody_id): a key is never sent twice.
func keV3Attempts(ctx context.Context, conn *pgx.Conn, keys []string, run, list, gate string) error {
	return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO ke_v3_retire_attempts(custody_id,run_id,list_sha256,gate_receipt_sha256)
 SELECT c.id,$2,$3,$4 FROM ke_v3_custody c WHERE c.object_key=ANY($1::text[]) ORDER BY c.id`, keys, run, list, gate)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(keys)) {
			return fmt.Errorf("attempt rows %d for %d keys: a key has no V3 custody", tag.RowsAffected(), len(keys))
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
		return fmt.Errorf("absent rows %d for %d keys", tag.RowsAffected(), len(keys))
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
// owner's hold: before a retire run and again after it.
func keV3WriteUnresolved(ctx context.Context, path string) error {
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 unresolved list: database unavailable")
	}
	defer conn.Close(context.Background())
	attempts, err := keV3Unresolved(ctx, conn)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "KE V3 unresolved attempts: %d (%s)\n", len(attempts), path)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.WriteFile(path, []byte(keV3AttemptLines(attempts)), 0o444)
}
