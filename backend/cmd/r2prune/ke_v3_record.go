package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

// keV3RecordMax bounds one recorded receipt: --apply takes every member's exact key lock in one transaction.
const keV3RecordMax = 1000

// keV3Querier is a connection or a transaction.
type keV3Querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// keV3Refusals is why each member may not enter custody now, by key: already in custody, in K, served by the live
// or rollback generation, or 0333's live refusal. It fills each member's identity from the live catalog first.
func keV3Refusals(ctx context.Context, q keV3Querier, members []keV3Custody, k, served map[string]bool) (map[string]string, error) {
	keys := make([]string, len(members))
	at := map[string]*keV3Custody{}
	for i := range members {
		keys[i] = members[i].Key
		at[keys[i]] = &members[i]
	}
	why := map[string]string{}
	rows, err := q.Query(ctx, `SELECT object_key FROM ke_v3_custody WHERE object_key = ANY($1::text[])`, keys)
	if err != nil {
		return nil, err
	}
	held, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	for _, key := range held {
		why[key] = "in_custody"
	}
	for _, key := range keys {
		switch {
		case why[key] != "":
		case k[key]:
			why[key] = "in_k"
		case served[key]:
			why[key] = "served_live_or_rollback"
		}
	}
	rows, err = q.Query(ctx, `SELECT k, coalesce(min(stream_id),0), coalesce(min(first_day)::text,''), coalesce(max(last_day)::text,'')
 FROM ke_v3_key_days($1::text[]) GROUP BY k`, keys)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var key, f, l string
		var s int64
		if err := rows.Scan(&key, &s, &f, &l); err != nil {
			return nil, err
		}
		at[key].Stream, at[key].FirstDay, at[key].LastDay = s, f, l
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	streams, firsts, lasts := make([]*int64, len(keys)), make([]*string, len(keys)), make([]*string, len(keys))
	for i, m := range members {
		if m.Stream != 0 && m.FirstDay != "" && m.LastDay != "" {
			streams[i], firsts[i], lasts[i] = &members[i].Stream, &members[i].FirstDay, &members[i].LastDay
		}
	}
	rows, err = q.Query(ctx, `SELECT k, why FROM ke_v3_refusals($1::text[], $2::bigint[], $3::text[]::date[], $4::text[]::date[]) WHERE why IS NOT NULL`,
		keys, streams, firsts, lasts)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var key, reason string
		if err := rows.Scan(&key, &reason); err != nil {
			return nil, err
		}
		if why[key] == "" {
			why[key] = reason
		}
	}
	return why, rows.Err()
}

// runKEV3Record seals one verified V3 batch as custody. The dry run (the default) reports on the live catalog. --apply
// does it again inside one transaction under the #797 drained fence and 0333's loader, NAS day-lane and key locks,
// refuses if any answer moved, and records the eligible keys in one receipt. Either way it writes, in --out:
// refused.tsv, eligible.tsv (key, size, ETag: the next retire gate's manifest), unresolved.tsv and summary.json, and
// on --apply custody-exclude.txt (every custody key, for the next copier run).
//
//	r2prune ke-v3-record --gate G --walker-sha256 W --ke-manifest M --ke-manifest-sha256 S --fresh-listing F \
//	                     --copier-root C --keep K... --served V --out O [--apply]
func runKEV3Record(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ke-v3-record", flag.ExitOnError)
	gateDir := fs.String("gate", "", "v3verify --md5 receipt directory")
	walker := fs.String("walker-sha256", "", "reviewed SHA-256 of v3walk.py")
	kePath := fs.String("ke-manifest", "", "the KE copy manifest, key<TAB>size")
	keSHA := fs.String("ke-manifest-sha256", "", "reviewed SHA-256 of --ke-manifest")
	freshPath := fs.String("fresh-listing", "", "r2prune list snapshot taken after the copy")
	root := fs.String("copier-root", "", "directory holding every v3copy ledger (ledger-*)")
	servedPath := fs.String("served", "", "keys the live and rollback generations serve, one per line")
	outDir := fs.String("out", "", "new report directory")
	apply := fs.Bool("apply", false, "record the eligible keys (default: report only)")
	var keepPaths multiFlag
	fs.Var(&keepPaths, "keep", "K roster JSONL (repeatable); every key in it is refused")
	fs.Parse(args)
	if *gateDir == "" || *walker == "" || *kePath == "" || *keSHA == "" || *freshPath == "" || *root == "" ||
		*servedPath == "" || *outDir == "" || len(keepPaths) == 0 {
		return errors.New("--gate, --walker-sha256, --ke-manifest, --ke-manifest-sha256, --fresh-listing, --copier-root, --served, --keep and --out are required")
	}
	in := newInputSet()
	read := func(_, path string) (sourceFile, error) { return in.file(path) }
	gate, err := readKEV3Gate(read, *gateDir, *walker)
	if err != nil {
		return err
	}
	if len(gate.Members) > keV3RecordMax {
		return fmt.Errorf("gate has %d keys: record at most %d per receipt", len(gate.Members), keV3RecordMax)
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
	busy, err := keV3Copying(*root)
	if err != nil {
		return err
	}
	if err := keV3NotCopying(gate.Members, busy); err != nil {
		return err
	}
	k, err := keV3KeySet(in, keepPaths)
	if err != nil {
		return err
	}
	served, err := readKeySet(read, "served", *servedPath, true)
	if err != nil {
		return err
	}
	endpoint, err := r2Endpoint()
	if err != nil {
		return err
	}
	endpointSHA := r2.EndpointSHA256(endpoint)
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 record: database unavailable")
	}
	defer conn.Close(context.Background())
	if err := os.Mkdir(*outDir, 0o755); err != nil {
		return err
	}
	why, err := keV3Refusals(ctx, conn, gate.Members, k, served)
	if err != nil {
		return err
	}
	var eligible []keV3Custody
	for _, m := range gate.Members {
		if why[m.Key] == "" {
			eligible = append(eligible, m)
		}
	}
	custody := []string(nil)
	if *apply && len(eligible) > 0 {
		opened := clock()
		err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			keys := make([]string, len(eligible))
			for i, m := range eligible {
				keys[i] = m.Key
			}
			if err := r2PruneCheckWireFence(ctx, tx, "stoarama", endpointSHA, opened, keys); err != nil {
				return err
			}
			var ok bool
			if err := tx.QueryRow(ctx, "SELECT ke_v3_wire_locks($1)", keys).Scan(&ok); err != nil || !ok {
				return fmt.Errorf("KE V3 record blocked: a loader, the NAS day lane or a key lock is busy (%v)", err)
			}
			again := append([]keV3Custody(nil), eligible...)
			moved, err := keV3Refusals(ctx, tx, again, k, served)
			if err != nil {
				return err
			}
			for i, m := range again {
				if moved[m.Key] != "" || m.Stream != eligible[i].Stream || m.FirstDay != eligible[i].FirstDay || m.LastDay != eligible[i].LastDay {
					return fmt.Errorf("KE key %s moved under the record locks (%s): nothing is recorded, run it again", m.Key, moved[m.Key])
				}
			}
			if err := recordKEV3Receipt(ctx, tx, keV3Receipt{EndpointSHA: endpointSHA, KEManifestSHA: ke.sha,
				ManifestSHA: gate.ManifestSHA, WalkSHA: gate.WalkSHA, WalkerSHA: gate.WalkerSHA, ReceiptSHA: gate.ReceiptSHA,
				VerifiedAt: gate.VerifiedAt, Members: eligible}); err != nil {
				return err
			}
			rows, err := tx.Query(ctx, `SELECT object_key FROM ke_v3_custody ORDER BY object_key COLLATE "C"`)
			if err != nil {
				return err
			}
			custody, err = pgx.CollectRows(rows, pgx.RowTo[string])
			return err
		})
		if err != nil {
			return err
		}
	}
	unresolved, err := keV3Unresolved(ctx, conn)
	if err != nil {
		return err
	}
	var refused, elig strings.Builder
	reasons := map[string]int{}
	var bytes int64
	for _, m := range gate.Members {
		if r := why[m.Key]; r != "" {
			reasons[r]++
			fmt.Fprintf(&refused, "%s\t%d\t%s\n", m.Key, m.Size, r)
			continue
		}
		fmt.Fprintf(&elig, "%s\t%d\t%s\n", m.Key, m.Size, m.ETag)
		bytes += m.Size
	}
	files := map[string]string{"refused.tsv": refused.String(), "eligible.tsv": elig.String(),
		"unresolved.tsv": keV3Lines(unresolved)}
	if custody != nil {
		files["custody-exclude.txt"] = keV3Lines(custody)
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(*outDir, name), []byte(body), 0o444); err != nil {
			return err
		}
	}
	summary := map[string]any{"gate_receipt_sha256": gate.ReceiptSHA, "manifest_sha256": gate.ManifestSHA,
		"gate_verified_at": gate.VerifiedAt.Format(time.RFC3339), "ke_manifest_sha256": ke.sha,
		"fresh_listing_sha256": fresh.sha, "endpoint_sha256": endpointSHA, "gate_keys": len(gate.Members),
		"eligible_keys": len(eligible), "eligible_bytes": bytes, "eligible_members_sha256": keV3MembersSHA(eligible),
		"refused": reasons, "unresolved_attempts": len(unresolved), "applied": custody != nil, "custody_keys": len(custody)}
	b, _ := json.MarshalIndent(summary, "", " ")
	fmt.Println(string(b))
	return os.WriteFile(filepath.Join(*outDir, "summary.json"), append(b, '\n'), 0o444)
}

func keV3Lines(lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	return strings.Join(lines, "\n") + "\n"
}

// keV3KeySet is every key a K roster names, whatever its source: phase 1 waives no K row.
func keV3KeySet(in *inputSet, paths []string) (map[string]bool, error) {
	set := map[string]bool{}
	for _, p := range paths {
		src, err := in.file(p)
		if err != nil {
			return nil, err
		}
		n := 0
		if err := src.eachLine(func(line string) error {
			var row struct {
				Key string `json:"key"`
			}
			if err := json.Unmarshal([]byte(line), &row); err != nil || row.Key == "" {
				return fmt.Errorf("%s: bad K row", p)
			}
			set[row.Key] = true
			n++
			return nil
		}); err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, fmt.Errorf("%s names no K rows: an empty K export refuses the run", p)
		}
	}
	return set, nil
}

// runKEV3Reconcile resolves attempted keys with no absence row by HEAD alone; it never sends a DELETE. An exact HTTP
// 404 records the key absent (with --apply); any other answer leaves it held. It writes --out/reconcile.tsv.
//
//	r2prune ke-v3-reconcile --out O [--apply]
func runKEV3Reconcile(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ke-v3-reconcile", flag.ExitOnError)
	outDir := fs.String("out", "", "new report directory")
	apply := fs.Bool("apply", false, "record the exact-404 keys absent (default: report only)")
	fs.Parse(args)
	if *outDir == "" {
		return errors.New("--out is required")
	}
	st, err := storeFromEnv()
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 reconcile: database unavailable")
	}
	defer conn.Close(context.Background())
	unresolved, err := keV3Unresolved(ctx, conn)
	if err != nil {
		return err
	}
	if err := os.Mkdir(*outDir, 0o755); err != nil {
		return err
	}
	var absent []string
	var report strings.Builder
	for _, line := range unresolved {
		key := strings.SplitN(line, "\t", 2)[0]
		status, _, _, _, err := st.headExact(ctx, key)
		if err == nil && status == http.StatusNotFound {
			absent = append(absent, key)
		}
		fmt.Fprintf(&report, "%s\t%d\t%v\n", line, status, err)
	}
	if *apply && len(absent) > 0 {
		if err := keV3Absent(ctx, conn, absent); err != nil {
			return err
		}
	}
	fmt.Printf("unresolved %d, exact 404 %d, recorded %v\n", len(unresolved), len(absent), *apply && len(absent) > 0)
	return os.WriteFile(filepath.Join(*outDir, "reconcile.tsv"), []byte(report.String()), 0o444)
}
