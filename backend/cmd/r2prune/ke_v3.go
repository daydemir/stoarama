package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"golang.org/x/text/unicode/norm"
)

// KE V3 custody (migration 0333): the append-only evidence that a keep-everything object has an exact copy on
// Durham's V3 (a v3verify --md5 receipt: V3 MD5 = the single-part R2 ETag), and the one-send-per-key attempt and
// exact-404 readback rows around retire --basis v3-custody.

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

// recordKEV3Receipt seals one receipt and its members in one transaction.
func recordKEV3Receipt(ctx context.Context, conn *pgx.Conn, rec keV3Receipt) error {
	var total int64
	for _, m := range rec.Members {
		total += m.Size
	}
	return insertKEV3Receipt(ctx, conn, rec, int64(len(rec.Members)), total, keV3MembersSHA(rec.Members))
}

func insertKEV3Receipt(ctx context.Context, conn *pgx.Conn, rec keV3Receipt, keys, total int64, seal string) error {
	return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var id int64
		if err := tx.QueryRow(ctx, `INSERT INTO ke_v3_receipts(bucket,endpoint_sha256,volume_uuid,mount,fs_type,ke_manifest_sha256,
 manifest_sha256,walk_sha256,walker_sha256,receipt_sha256,keys,bytes,members_sha256,verified_at)
 VALUES ('stoarama',$1,'1AB69FCC-F409-3CC0-9215-B7AC35609F21','/Volumes/V3','hfs',$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING id`,
			rec.EndpointSHA, rec.KEManifestSHA, rec.ManifestSHA, rec.WalkSHA, rec.WalkerSHA, rec.ReceiptSHA, keys, total, seal,
			rec.VerifiedAt).Scan(&id); err != nil {
			return err
		}
		for _, m := range rec.Members {
			if _, err := tx.Exec(ctx, `INSERT INTO ke_v3_custody(receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,first_day,last_day)
 VALUES ($1,$2,$3,$4,$5,$6,$7::date,$8::date)`, id, m.Key, m.Size, m.ETag, m.NFD, m.Stream, m.FirstDay, m.LastDay); err != nil {
				return err
			}
		}
		return nil
	})
}

// keV3Attempts commits this run's one attempt per key before any wire call. A key attempted before, by any run,
// refuses the whole batch (UNIQUE custody_id): a key is never sent twice.
func keV3Attempts(ctx context.Context, conn *pgx.Conn, keys []string, run, list, gate string) error {
	tag, err := conn.Exec(ctx, `INSERT INTO ke_v3_retire_attempts(custody_id,run_id,list_sha256,gate_receipt_sha256)
 SELECT c.id,$2,$3,$4 FROM ke_v3_custody c WHERE c.object_key=ANY($1::text[]) ORDER BY c.id`, keys, run, list, gate)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(keys)) {
		return fmt.Errorf("attempt rows %d for %d keys: a key has no V3 custody", tag.RowsAffected(), len(keys))
	}
	return nil
}

// keV3Absent records the exact-404 readback for keys whose HEAD answered exactly 404 after the send.
func keV3Absent(ctx context.Context, conn *pgx.Conn, keys []string) error {
	tag, err := conn.Exec(ctx, `INSERT INTO ke_v3_retire_absent(attempt_id,head_status)
 SELECT a.id,404 FROM ke_v3_retire_attempts a JOIN ke_v3_custody c ON c.id=a.custody_id WHERE c.object_key=ANY($1::text[])`, keys)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(keys)) {
		return fmt.Errorf("absent rows %d for %d keys", tag.RowsAffected(), len(keys))
	}
	return nil
}

// keV3VolumeUUID is Durham's V3 volume, the only custody target; 0333 checks the same constant.
const keV3VolumeUUID = "1AB69FCC-F409-3CC0-9215-B7AC35609F21"

var (
	keV3Hex64 = regexp.MustCompile(`^[a-f0-9]{64}$`)
	keV3ETag  = regexp.MustCompile(`^[a-f0-9]{32}$`)
	keV3RunID = regexp.MustCompile(`^[A-Za-z0-9._:-]{8,128}$`)
)

// keV3Gate is one v3verify --md5 receipt directory, checked end to end: receipt.json passes with md5 under the
// pinned walker, manifest.tsv and walk.jsonl are exactly the bytes it hashed, and every walk line is ok with the
// manifest's size and MD5 = ETag, for the NFD form of exactly that key, in key order.
type keV3Gate struct {
	ReceiptSHA, ManifestSHA, WalkSHA, WalkerSHA string
	VerifiedAt                                  time.Time
	Members                                     []keV3Custody // Key, Size, ETag, NFD; identity is not the gate's
}

func readKEV3Gate(read func(string, string) (sourceFile, error), dir, walker string) (keV3Gate, error) {
	var g keV3Gate
	rec, err := read("gate_receipt", filepath.Join(dir, "receipt.json"))
	if err != nil {
		return g, err
	}
	var r struct {
		ManifestSHA  string `json:"manifest_sha256"`
		ManifestKeys int    `json:"manifest_keys"`
		UUID         string `json:"v3_uuid"`
		Mount        string `json:"mount"`
		FS           string `json:"fs_type"`
		MD5          bool   `json:"md5"`
		VerifiedAt   string `json:"verified_at"`
		WalkSHA      string `json:"walk_sha256"`
		WalkerSHA    string `json:"walker_sha256"`
		Match        int    `json:"match"`
		Missing      int    `json:"missing"`
		Differ       int    `json:"differ"`
		Clash        int    `json:"clash"`
		Pass         bool   `json:"pass"`
	}
	if err := json.Unmarshal(rec.data, &r); err != nil {
		return g, fmt.Errorf("gate receipt: %w", err)
	}
	if !r.Pass || !r.MD5 || r.Missing+r.Differ+r.Clash != 0 || r.Match != r.ManifestKeys || r.ManifestKeys == 0 {
		return g, errors.New("gate receipt is not a passing v3verify --md5 receipt with every key matched")
	}
	if r.UUID != keV3VolumeUUID || r.Mount != "/Volumes/V3" || r.FS != "hfs" {
		return g, errors.New("gate receipt is not for the V3 volume")
	}
	if !keV3Hex64.MatchString(walker) || r.WalkerSHA != walker {
		return g, fmt.Errorf("gate walker %s is not the pinned --walker-sha256", r.WalkerSHA)
	}
	if g.VerifiedAt, err = time.Parse(time.RFC3339, r.VerifiedAt); err != nil {
		return g, errors.New("gate receipt has no verified_at")
	}
	manifest, err := read("gate_manifest", filepath.Join(dir, "manifest.tsv"))
	if err != nil {
		return g, err
	}
	walk, err := read("gate_walk", filepath.Join(dir, "walk.jsonl"))
	if err != nil {
		return g, err
	}
	if manifest.sha != r.ManifestSHA || walk.sha != r.WalkSHA {
		return g, errors.New("gate manifest.tsv or walk.jsonl is not the bytes its receipt hashed")
	}
	seen := map[string]bool{}
	if err := manifest.eachTSV(3, func(c []string) error {
		size, err := strconv.ParseInt(c[1], 10, 64)
		if err != nil || size <= 0 || !keV3ETag.MatchString(c[2]) || seen[c[0]] || !norm.NFC.IsNormalString(c[0]) {
			return fmt.Errorf("gate manifest row %q: want a unique NFC key, a positive size and a single-part ETag", c[0])
		}
		seen[c[0]] = true
		g.Members = append(g.Members, keV3Custody{Key: c[0], Size: size, ETag: c[2]})
		return nil
	}); err != nil {
		return g, err
	}
	sort.Slice(g.Members, func(i, j int) bool { return g.Members[i].Key < g.Members[j].Key })
	i := 0
	if err := walk.eachLine(func(line string) error {
		var row [4]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		size, _ := row[1].(float64)
		digest, _ := row[2].(string)
		nfd, _ := row[3].(string)
		if i >= len(g.Members) || row[0] != "ok" {
			return errors.New("walk line is extra or not ok")
		}
		m := &g.Members[i]
		if nfd != norm.NFD.String(m.Key) || int64(size) != m.Size || digest != m.ETag {
			return fmt.Errorf("walk line for %q does not prove its manifest size and MD5", m.Key)
		}
		m.NFD = []byte(nfd)
		i++
		return nil
	}); err != nil {
		return g, err
	}
	if i != len(g.Members) || i != r.ManifestKeys {
		return g, fmt.Errorf("gate walk proves %d of %d keys", i, len(g.Members))
	}
	g.ReceiptSHA, g.ManifestSHA, g.WalkSHA, g.WalkerSHA = rec.sha, manifest.sha, walk.sha, walker
	return g, nil
}

// keV3Copied refuses a key a copier could still write: every key must be in a DONE listing taken after its copier
// exited, or in a ledger chunk whose curl exited 0, and in no chunk that has not finished.
func keV3Copied(in *inputSet, keys []keV3Custody, done, ledgers []string) error {
	copied, busy, err := keV3Ledgers(in, ledgers)
	if err != nil {
		return err
	}
	for _, p := range done {
		f, err := in.file(p)
		if err != nil {
			return err
		}
		if err := f.eachTSV(2, func(c []string) error {
			n, err := strconv.ParseInt(c[1], 10, 64)
			copied[c[0]] = n
			return err
		}); err != nil {
			return err
		}
	}
	if err := keV3NotBusy(keys, busy); err != nil {
		return err
	}
	for _, m := range keys {
		if n, ok := copied[m.Key]; !ok || n != m.Size {
			return fmt.Errorf("%q is in no finished exit-0 chunk or DONE listing at its size", m.Key)
		}
	}
	return nil
}

func keV3NotBusy(keys []keV3Custody, busy map[string]bool) error {
	for _, m := range keys {
		if busy[m.Key] {
			return fmt.Errorf("%q is in a copier chunk that has not finished", m.Key)
		}
	}
	return nil
}

// keV3Ledgers reads v3copy --ledger directories: each chunk-N.tsv (key<TAB>size) is written before its curl starts,
// and its chunks.jsonl line, with the members' hash and the curl exit, after it ends. copied holds the members of
// exit-0 chunks at their size; busy holds the members of chunks with no line yet.
func keV3Ledgers(in *inputSet, ledgers []string) (map[string]int64, map[string]bool, error) {
	copied, busy := map[string]int64{}, map[string]bool{}
	type chunk struct {
		Chunk int    `json:"chunk"`
		Exit  *int   `json:"exit"`
		SHA   string `json:"members_sha256"`
	}
	for _, dir := range ledgers {
		log, err := in.file(filepath.Join(dir, "chunks.jsonl"))
		if err != nil {
			return nil, nil, err
		}
		finished := map[string]chunk{}
		if err := log.eachLine(func(line string) error {
			var c chunk
			if err := json.Unmarshal([]byte(line), &c); err != nil || c.Exit == nil {
				return errors.New("bad chunks.jsonl line")
			}
			finished[fmt.Sprintf("chunk-%05d.tsv", c.Chunk)] = c
			return nil
		}); err != nil {
			return nil, nil, err
		}
		chunks, err := filepath.Glob(filepath.Join(dir, "chunk-*.tsv"))
		if err != nil {
			return nil, nil, err
		}
		for _, p := range chunks {
			f, err := in.file(p)
			if err != nil {
				return nil, nil, err
			}
			done, ok := finished[filepath.Base(p)]
			if ok && done.SHA != f.sha {
				return nil, nil, fmt.Errorf("%s is not the members its chunks.jsonl line hashed", p)
			}
			if err := f.eachTSV(2, func(c []string) error {
				n, err := strconv.ParseInt(c[1], 10, 64)
				switch {
				case !ok:
					busy[c[0]] = true
				case *done.Exit == 0:
					copied[c[0]] = n
				}
				return err
			}); err != nil {
				return nil, nil, err
			}
		}
	}
	return copied, busy, nil
}

// keV3Identity is each key's live catalog identity (its stream, first and last local day) and why it may not enter
// custody now, or "". ke_v3_refusal refuses a key with no identity, a NULL stream or window, or a second stream.
func keV3Identity(ctx context.Context, conn *pgx.Conn, members []keV3Custody) (map[string]string, error) {
	keys := make([]string, len(members))
	for i, m := range members {
		keys[i] = m.Key
	}
	rows, err := conn.Query(ctx, `SELECT k, coalesce(d.s,0), coalesce(d.f::text,''), coalesce(d.l::text,''),
 coalesce(ke_v3_refusal(k, d.s, d.f, d.l), '')
 FROM unnest($1::text[]) k CROSS JOIN LATERAL (SELECT min(stream_id) s, min(first_day) f, max(last_day) l
  FROM ke_v3_key_days(k)) d`, keys)
	if err != nil {
		return nil, err
	}
	at := map[string]*keV3Custody{}
	for i := range members {
		at[members[i].Key] = &members[i]
	}
	why := map[string]string{}
	for rows.Next() {
		var k, reason string
		var s int64
		var f, l string
		if err := rows.Scan(&k, &s, &f, &l, &reason); err != nil {
			return nil, err
		}
		at[k].Stream, at[k].FirstDay, at[k].LastDay = s, f, l
		why[k] = reason
	}
	return why, rows.Err()
}

// runKEV3Record seals one verified V3 batch as custody. Dry run (the default) only reports; --apply records every
// eligible key in one receipt and writes the copier exclusion (every custody key) beside the report.
//
//	r2prune ke-v3-record --gate G --walker-sha256 W --ke-manifest M --ke-manifest-sha256 S --fresh-listing F \
//	                     [--copied DONE...] [--copier-ledger DIR...] --out O [--apply]
func runKEV3Record(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ke-v3-record", flag.ExitOnError)
	gateDir := fs.String("gate", "", "v3verify --md5 receipt directory")
	walker := fs.String("walker-sha256", "", "reviewed SHA-256 of v3walk.py")
	kePath := fs.String("ke-manifest", "", "the KE copy manifest, key<TAB>size")
	keSHA := fs.String("ke-manifest-sha256", "", "reviewed SHA-256 of --ke-manifest")
	freshPath := fs.String("fresh-listing", "", "r2prune list snapshot taken after the copy")
	outDir := fs.String("out", "", "new report directory")
	apply := fs.Bool("apply", false, "record the eligible keys (default: report only)")
	var done, ledgers multiFlag
	fs.Var(&done, "copied", "DONE listing taken after its copier exited, key<TAB>size (repeatable)")
	fs.Var(&ledgers, "copier-ledger", "v3copy --ledger directory (repeatable)")
	fs.Parse(args)
	if *gateDir == "" || *walker == "" || *kePath == "" || *keSHA == "" || *freshPath == "" || *outDir == "" ||
		len(done)+len(ledgers) == 0 {
		return errors.New("--gate, --walker-sha256, --ke-manifest, --ke-manifest-sha256, --fresh-listing, --out and --copied or --copier-ledger are required")
	}
	in := newInputSet()
	read := func(_, path string) (sourceFile, error) { return in.file(path) }
	gate, err := readKEV3Gate(read, *gateDir, *walker)
	if err != nil {
		return err
	}
	ke, err := in.file(*kePath)
	if err != nil {
		return err
	}
	if ke.sha != *keSHA {
		return fmt.Errorf("--ke-manifest SHA-256 %s is not the reviewed %s", ke.sha, *keSHA)
	}
	keSize := map[string]int64{}
	if err := ke.eachTSV(2, func(c []string) error {
		n, err := strconv.ParseInt(c[1], 10, 64)
		keSize[c[0]] = n
		return err
	}); err != nil {
		return err
	}
	fresh, err := in.file(*freshPath)
	if err != nil {
		return err
	}
	live := map[string]object{}
	if err := eachSnapshot(fresh.data, func(o object) error { live[o.Key] = o; return nil }); err != nil {
		return err
	}
	for _, m := range gate.Members {
		if n, ok := keSize[m.Key]; !ok || n != m.Size {
			return fmt.Errorf("%q is not in the KE manifest at its size", m.Key)
		}
		if o, ok := live[m.Key]; !ok || o.Size != m.Size || o.ETag != m.ETag {
			return fmt.Errorf("%q is not in the fresh listing at its gate size and ETag", m.Key)
		}
	}
	if err := keV3Copied(in, gate.Members, done, ledgers); err != nil {
		return err
	}
	endpoint, err := r2Endpoint()
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 record: database unavailable")
	}
	defer conn.Close(context.Background())
	why, err := keV3Identity(ctx, conn, gate.Members)
	if err != nil {
		return err
	}
	if err := os.Mkdir(*outDir, 0o755); err != nil {
		return err
	}
	var eligible []keV3Custody
	var refused strings.Builder
	reasons := map[string]int{}
	var bytes int64
	for _, m := range gate.Members {
		if why[m.Key] != "" {
			reasons[why[m.Key]]++
			fmt.Fprintf(&refused, "%s\t%d\t%s\n", m.Key, m.Size, why[m.Key])
			continue
		}
		eligible = append(eligible, m)
		bytes += m.Size
	}
	unresolved, err := keV3Unresolved(ctx, conn)
	if err != nil {
		return err
	}
	summary := map[string]any{"gate_receipt_sha256": gate.ReceiptSHA, "manifest_sha256": gate.ManifestSHA,
		"ke_manifest_sha256": ke.sha, "fresh_listing_sha256": fresh.sha, "endpoint_sha256": r2.EndpointSHA256(endpoint),
		"gate_keys": len(gate.Members), "eligible_keys": len(eligible), "eligible_bytes": bytes,
		"eligible_members_sha256": keV3MembersSHA(eligible), "refused": reasons,
		"unresolved_attempts": len(unresolved), "applied": *apply && len(eligible) > 0}
	if err := os.WriteFile(filepath.Join(*outDir, "refused.tsv"), []byte(refused.String()), 0o644); err != nil {
		return err
	}
	if *apply && len(eligible) > 0 {
		if err := recordKEV3Receipt(ctx, conn, keV3Receipt{EndpointSHA: r2.EndpointSHA256(endpoint), KEManifestSHA: ke.sha,
			ManifestSHA: gate.ManifestSHA, WalkSHA: gate.WalkSHA, WalkerSHA: gate.WalkerSHA, ReceiptSHA: gate.ReceiptSHA,
			VerifiedAt: gate.VerifiedAt, Members: eligible}); err != nil {
			return err
		}
		var custody []string
		if err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
			rows, _ := tx.Query(ctx, `SELECT object_key FROM ke_v3_custody ORDER BY object_key COLLATE "C"`)
			custody, err = pgx.CollectRows(rows, pgx.RowTo[string])
			return err
		}); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(*outDir, "custody-exclude.txt"), []byte(strings.Join(custody, "\n")+"\n"), 0o444); err != nil {
			return err
		}
		summary["custody_keys"] = len(custody)
	}
	b, _ := json.MarshalIndent(summary, "", " ")
	fmt.Println(string(b))
	return os.WriteFile(filepath.Join(*outDir, "summary.json"), append(b, '\n'), 0o644)
}

// keV3Unresolved lists keys some run attempted and no readback has yet proven absent. They stay held: no run
// retries them, and the NAS runner keeps them out of admission until an exact 404 or the owner reconciles them.
func keV3Unresolved(ctx context.Context, conn *pgx.Conn) ([]string, error) {
	rows, _ := conn.Query(ctx, `SELECT c.object_key FROM ke_v3_retire_attempts a JOIN ke_v3_custody c ON c.id = a.custody_id
 WHERE NOT EXISTS(SELECT 1 FROM ke_v3_retire_absent x WHERE x.attempt_id = a.id) ORDER BY c.object_key COLLATE "C"`)
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// keV3Store is the live store for retire --basis v3-custody. Each batch goes through the unchanged #797 wire guard
// with one more admission in the same transaction G, under the same locks:
//  1. 0333's loader, NAS day-lane and per-key try-locks (ke_v3_wire_locks);
//  2. a pre-check: custody at the gate's size and ETag on this endpoint, never attempted, no live refusal;
//  3. this run's attempt rows, committed on a second connection, so a key is never sent twice;
//  4. ke_v3_retire_admit per key (custody, this run's attempt for this gate, not retired, no live refusal);
//  5. inside the send, an exact HEAD per key (HTTP 200, the custody size and ETag, no version id), then the
//     store's own multipart check and the one DeleteObjects.
//
// After the guard returns, every attempted key is read back: only an exact HTTP 404 records it absent. Anything
// else stays held and is reported; nothing is retried.
type keV3Store struct {
	store
	want            map[string]keV3Custody
	run, list, gate string
}

func (s keV3Store) DeleteObjects(ctx context.Context, keys []string) ([]string, map[string]string, error) {
	marked := false
	inner := s.store
	inner.wireGuard = func(ctx context.Context, bucket string, keys []string, send func(context.Context) error) error {
		return r2PruneLiveWireWith(ctx, bucket, s.endpointSHA, s.opened, keys, func(ctx context.Context, tx pgx.Tx) error {
			return s.admit(ctx, tx, keys, &marked)
		}, func(ctx context.Context) error {
			for _, k := range keys {
				status, size, etag, version, err := s.headExact(ctx, k)
				if err != nil || status != http.StatusOK || size != s.want[k].Size || etag != s.want[k].ETag || version != "" {
					return fmt.Errorf("KE key %s is not its V3 custody object at the wire (HTTP %d, %d bytes, ETag %q, version %q, %v)",
						k, status, size, etag, version, err)
				}
			}
			return send(ctx)
		})
	}
	deleted, failed, err := inner.DeleteObjects(ctx, keys)
	if !marked {
		return deleted, failed, err
	}
	held, gone := s.readback(ctx, keys)
	if gone != nil {
		gone = fmt.Errorf("readback: %w", gone)
	}
	if err = errors.Join(err, gone); err != nil {
		return nil, nil, fmt.Errorf("%w (held after readback: %d of %d)", err, len(held), len(keys))
	}
	for k, why := range held {
		failed[k] = why
	}
	return deleted, failed, nil
}

func (s keV3Store) admit(ctx context.Context, tx pgx.Tx, keys []string, marked *bool) error {
	var ok bool
	if err := tx.QueryRow(ctx, "SELECT ke_v3_wire_locks($1)", keys).Scan(&ok); err != nil {
		return fmt.Errorf("KE V3 wire locks: %w", err)
	}
	if !ok {
		return errors.New("KE V3 wire blocked: a loader, the NAS day lane or a key lock is busy")
	}
	sizes, etags := make([]int64, len(keys)), make([]string, len(keys))
	for i, k := range keys {
		sizes[i], etags[i] = s.want[k].Size, s.want[k].ETag
	}
	var key, why string
	err := tx.QueryRow(ctx, `SELECT k, why FROM (SELECT u.k, CASE WHEN c.id IS NULL THEN 'no_custody'
  WHEN c.size_bytes <> u.s OR c.etag <> u.e THEN 'custody_differs_from_gate'
  WHEN x.endpoint_sha256 <> $4 THEN 'custody_on_another_endpoint'
  WHEN EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id) THEN 'attempted_before'
  ELSE ke_v3_refusal(u.k, c.stream_id, c.first_day, c.last_day) END
 FROM unnest($1::text[], $2::bigint[], $3::text[]) u(k, s, e)
 LEFT JOIN ke_v3_custody c ON c.object_key = u.k LEFT JOIN ke_v3_receipts x ON x.id = c.receipt_id) v(k, why)
 WHERE why IS NOT NULL LIMIT 1`, keys, sizes, etags, s.endpointSHA).Scan(&key, &why)
	if err == nil {
		return fmt.Errorf("KE key %s refused before its attempt: %s", key, why)
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("KE V3 pre-check: %w", err)
	}
	mark, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 attempt database unavailable")
	}
	defer mark.Close(context.Background())
	if _, err := mark.Exec(ctx, "SET lock_timeout = '5s'"); err != nil {
		return err
	}
	if err := keV3Attempts(ctx, mark, keys, s.run, s.list, s.gate); err != nil {
		return fmt.Errorf("KE V3 attempt: %w", err)
	}
	*marked = true
	if _, err := tx.Exec(ctx, "SELECT ke_v3_retire_admit(k, $2, $3) FROM unnest($1::text[]) k", keys, s.run, s.gate); err != nil {
		return fmt.Errorf("KE V3 wire admission: %w", err)
	}
	return nil
}

// readback HEADs every attempted key once and records the exact-404 ones absent. held names every other key and
// what its HEAD answered.
func (s keV3Store) readback(ctx context.Context, keys []string) (map[string]string, error) {
	held := map[string]string{}
	var absent []string
	for _, k := range keys {
		status, _, _, _, err := s.headExact(ctx, k)
		if err == nil && status == http.StatusNotFound {
			absent = append(absent, k)
			continue
		}
		held[k] = fmt.Sprintf("held: readback HTTP %d %v", status, err)
	}
	if len(absent) == 0 {
		return held, nil
	}
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return held, errors.New("KE V3 absent database unavailable")
	}
	defer conn.Close(context.Background())
	return held, keV3Absent(ctx, conn, absent)
}

// headExact is one no-retry HEAD and the exact status it answered: 200 with the object's size, ETag and version id,
// or the provider's HTTP error status (a 404 is an answer, not an error). Anything without a raw status is an error.
func (s store) headExact(ctx context.Context, key string) (int, int64, string, string, error) {
	out, err := s.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)}, func(o *s3.Options) {
		o.Retryer = noRetry()
	})
	var re *awshttp.ResponseError
	if errors.As(err, &re) && re.Response != nil {
		return re.Response.StatusCode, 0, "", "", nil
	}
	if err != nil {
		return 0, 0, "", "", err
	}
	status, err := rawStatus(out.ResultMetadata)
	if err != nil || out.ContentLength == nil {
		return 0, 0, "", "", fmt.Errorf("head %q: no raw status or content length", key)
	}
	return status, *out.ContentLength, trimETag(aws.ToString(out.ETag)), aws.ToString(out.VersionId), nil
}
