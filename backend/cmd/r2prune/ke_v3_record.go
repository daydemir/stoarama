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

	"github.com/jackc/pgx/v5"
)

// keV3RecordMax bounds one recorded receipt: --apply takes every member's exact key lock in one transaction.
const keV3RecordMax = 1000

// keV3RecordLockedTest, set only by tests, runs inside the record's locked transaction before its evidence re-check.
var keV3RecordLockedTest func(context.Context, pgx.Tx) error

// keV3Querier is a connection or a transaction.
type keV3Querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// keV3Refusals is why each member may not enter custody now, by key: already in custody, in K, served by the live
// or rollback generation, or the live refusal under the record's class (ke_v3_refusals_under: a day-unit reason
// the class would waive is set aside). It fills each member's identity from the live catalog first.
func keV3Refusals(ctx context.Context, q keV3Querier, members []keV3Custody, k, served map[string]bool, class keV3Supersede) (map[string]string, error) {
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
	rows, err = q.Query(ctx, `SELECT k, why FROM ke_v3_refusals_under($1::ke_v3_waiver_class, $2::text[], $3::bigint[],
 $4::text[]::date[], $5::text[]::date[], $6::bigint[]) WHERE why IS NOT NULL`, append([]any{class.class()}, keV3Identities(members)...)...)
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

// keV3Identities are each member's key, catalog identity (NULL when unknown) and size, as the SQL judges take them.
func keV3Identities(members []keV3Custody) []any {
	n := len(members)
	keys, streams, firsts, lasts, sizes := make([]string, n), make([]*int64, n), make([]*string, n), make([]*string, n), make([]int64, n)
	for i, m := range members {
		keys[i], sizes[i] = m.Key, m.Size
		if m.Stream != 0 && m.FirstDay != "" && m.LastDay != "" {
			streams[i], firsts[i], lasts[i] = &members[i].Stream, &members[i].FirstDay, &members[i].LastDay
		}
	}
	return []any{keys, streams, firsts, lasts, sizes}
}

// keV3Evidence reports the nas_terminal evidence of every day unit naming a member, from the same SQL judge the
// record's statement waives with: waived.tsv (key, size, unit, kind, evidence) for the eligible keys, held.tsv (key,
// size, unit, cause) for each unit that cannot be waived, and each eligible waived key's kind (legacy when any of its
// units is legacy_names_terminal).
func keV3Evidence(ctx context.Context, q keV3Querier, members []keV3Custody, why map[string]string) (waived, held string, kinds map[string]string, err error) {
	rows, err := q.Query(ctx, `SELECT e.k, e.unit_id, coalesce(e.kind::text, ''), coalesce(e.cause::text, ''), e.evidence_sha256
 FROM ke_v3_nas_terminal_evidence($1::text[], $2::bigint[], $3::text[]::date[], $4::text[]::date[], $5::bigint[]) e
 ORDER BY e.k COLLATE "C", e.unit_id`, keV3Identities(members)...)
	if err != nil {
		return "", "", nil, err
	}
	size := map[string]int64{}
	for _, m := range members {
		size[m.Key] = m.Size
	}
	var w, h strings.Builder
	kinds = map[string]string{}
	for rows.Next() {
		var key, kind, cause, evidence string
		var unit int64
		if err := rows.Scan(&key, &unit, &kind, &cause, &evidence); err != nil {
			return "", "", nil, err
		}
		switch {
		case cause != "":
			fmt.Fprintf(&h, "%s\t%d\t%d\t%s\n", key, size[key], unit, cause)
		case why[key] == "":
			fmt.Fprintf(&w, "%s\t%d\t%d\t%s\t%s\n", key, size[key], unit, kind, evidence)
			if kinds[key] != "legacy_names_terminal" {
				kinds[key] = kind
			}
		}
	}
	return w.String(), h.String(), kinds, rows.Err()
}

// runKEV3Record seals one verified V3 batch as custody. The gate must be within the reviewed --gate-max-age. The dry
// run (the default) reports on the live catalog. --apply does it again inside one transaction under the #797 drained
// fence and 0333's loader, NAS day-lane and key locks: the gate is still fresh, every input file still hashes to what
// was read, no copier may still write a key, and no answer moved; then it records the eligible keys in one receipt. Either way it writes, in --out:
// refused.tsv, eligible.tsv (key, size, ETag: the next retire gate's manifest), waived.tsv and held.tsv (each day
// unit's nas_terminal evidence), unresolved.tsv and summary.json, and on --apply custody-exclude.txt (every custody
// key, for the next copier run). --supersede nas_terminal (0334) sets aside each day-unit reason whose unit passes
// and writes its waiver in the record's one statement; the database re-judges and seals them.
//
//	r2prune ke-v3-record --gate G --walker-sha256 W --ke-manifest M --ke-manifest-sha256 S --fresh-listing F \
//	                     --copier-root C --keep K... --served V --gate-max-age D --out O [--supersede nas_terminal] [--apply]
//
// The served set is --served plus every key of every generation the R2 registry holds (keV3ReadRegistry); --apply
// also requires the public pin to be that registry's live generation, and the registry unchanged.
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
	supersedeName := fs.String("supersede", "", "waiver class to apply: nas_terminal (default: none)")
	maxAge := fs.Duration("gate-max-age", 0, "the reviewed oldest gate this record accepts (at most "+keV3GateMaxAge.String()+")")
	var keepPaths multiFlag
	fs.Var(&keepPaths, "keep", "K roster JSONL (repeatable); every key in it is refused")
	fs.Parse(args)
	if *gateDir == "" || *walker == "" || *kePath == "" || *keSHA == "" || *freshPath == "" || *root == "" ||
		*servedPath == "" || *outDir == "" || len(keepPaths) == 0 {
		return errors.New("--gate, --walker-sha256, --ke-manifest, --ke-manifest-sha256, --fresh-listing, --copier-root, --served, --keep and --out are required")
	}
	supersede, err := parseKEV3Supersede(*supersedeName)
	if err != nil {
		return err
	}
	in := newInputSet()
	read := func(_, path string) (sourceFile, error) { return in.file(path) }
	if err := keV3MaxAge(*maxAge); err != nil {
		return err
	}
	gate, err := readKEV3Gate(read, *gateDir, *walker)
	if err != nil {
		return err
	}
	if err := keV3Fresh(gate, *maxAge); err != nil {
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
	st, err := storeFromEnv()
	if err != nil {
		return err
	}
	reg, err := keV3ReadRegistry(ctx, st.s3, st.bucket)
	if err != nil {
		return err
	}
	served, err := readKeySet(read, "served", *servedPath, true)
	if err != nil {
		return err
	}
	for key := range reg.Keys {
		served[key] = true
	}
	endpointSHA := st.endpointSHA
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 record: database unavailable")
	}
	defer conn.Close(context.Background())
	if err := os.Mkdir(*outDir, 0o755); err != nil {
		return err
	}
	why, err := keV3Refusals(ctx, conn, gate.Members, k, served, supersede)
	if err != nil {
		return err
	}
	waived, held, kinds, err := keV3Evidence(ctx, conn, gate.Members, why)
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
	var sealed int64
	var sealedSHA string
	if *apply && len(eligible) > 0 {
		err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			keys := make([]string, len(eligible))
			for i, m := range eligible {
				keys[i] = m.Key
			}
			if err := r2PruneCheckWireFence(ctx, tx, "stoarama", endpointSHA, st.opened, keys); err != nil {
				return err
			}
			var ok bool
			if err := tx.QueryRow(ctx, "SELECT ke_v3_wire_locks($1)", keys).Scan(&ok); err != nil || !ok {
				return fmt.Errorf("KE V3 record blocked: a loader, the NAS day lane or a key lock is busy (%v)", err)
			}
			if err := keV3PinIs(ctx, tx, reg.Live); err != nil {
				return err
			}
			if err := reg.unchanged(ctx, st.s3, st.bucket); err != nil {
				return err
			}
			if err := keV3Fresh(gate, *maxAge); err != nil {
				return err
			}
			if err := keV3Unchanged(in); err != nil {
				return err
			}
			busy, err := keV3Copying(*root)
			if err != nil {
				return err
			}
			if err := keV3NotCopying(eligible, busy); err != nil {
				return err
			}
			again := append([]keV3Custody(nil), eligible...)
			moved, err := keV3Refusals(ctx, tx, again, k, served, supersede)
			if err != nil {
				return err
			}
			for i, m := range again {
				if moved[m.Key] != "" || m.Stream != eligible[i].Stream || m.FirstDay != eligible[i].FirstDay || m.LastDay != eligible[i].LastDay {
					return fmt.Errorf("KE key %s moved under the record locks (%s): nothing is recorded, run it again", m.Key, moved[m.Key])
				}
			}
			if keV3RecordLockedTest != nil {
				if err := keV3RecordLockedTest(ctx, tx); err != nil {
					return err
				}
			}
			// The waivers the statement seals are judged again under the locks: their evidence must be what was reported.
			locked, _, _, err := keV3Evidence(ctx, tx, again, moved)
			if err != nil {
				return err
			}
			if locked != waived {
				return errors.New("KE V3 waiver evidence moved under the record locks: nothing is recorded, run it again")
			}
			if err := recordKEV3Receipt(ctx, tx, keV3Receipt{EndpointSHA: endpointSHA, KEManifestSHA: ke.sha,
				ManifestSHA: gate.ManifestSHA, WalkSHA: gate.WalkSHA, WalkerSHA: gate.WalkerSHA, ReceiptSHA: gate.ReceiptSHA,
				VerifiedAt: gate.VerifiedAt, Members: eligible, Supersede: supersede}); err != nil {
				return err
			}
			if err := tx.QueryRow(ctx, `SELECT waivers, waivers_sha256 FROM ke_v3_receipts WHERE members_sha256 = $1`,
				keV3MembersSHA(eligible)).Scan(&sealed, &sealedSHA); err != nil {
				return err
			}
			if sealed != int64(strings.Count(waived, "\n")) {
				return fmt.Errorf("KE V3 receipt sealed %d waivers, the report has %d: nothing is recorded", sealed, strings.Count(waived, "\n"))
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
	waivedKeys, waivedBytes := map[string]int{}, map[string]int64{}
	var bytes int64
	for _, m := range gate.Members {
		if r := why[m.Key]; r != "" {
			reasons[r]++
			fmt.Fprintf(&refused, "%s\t%d\t%s\n", m.Key, m.Size, r)
			continue
		}
		fmt.Fprintf(&elig, "%s\t%d\t%s\n", m.Key, m.Size, m.ETag)
		bytes += m.Size
		if kind := kinds[m.Key]; kind != "" {
			waivedKeys[kind]++
			waivedBytes[kind] += m.Size
		}
	}
	files := map[string]string{"refused.tsv": refused.String(), "eligible.tsv": elig.String(),
		"unresolved.tsv": keV3AttemptLines(unresolved), "waived.tsv": waived, "held.tsv": held}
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
		"refused": reasons, "supersede": *supersedeName, "waived_keys": waivedKeys, "waived_bytes": waivedBytes,
		"unresolved_attempts": len(unresolved), "applied": custody != nil, "custody_keys": len(custody),
		"sealed_waivers": sealed, "sealed_waivers_sha256": sealedSHA,
		"registry_live": reg.Live, "registry_sha256": reg.Digest, "registry_generations": reg.Generations, "registry_keys": len(reg.Keys)}
	b, _ := json.MarshalIndent(summary, "", " ")
	fmt.Println(string(b))
	return os.WriteFile(filepath.Join(*outDir, "summary.json"), append(b, '\n'), 0o444)
}

// keV3Unchanged re-reads every input file a record read and refuses if any no longer hashes to what was judged.
func keV3Unchanged(in *inputSet) error {
	again := newInputSet()
	for path, f := range in.files {
		g, err := again.file(path)
		if err != nil || g.sha != f.sha {
			return fmt.Errorf("input %s changed under the record locks: nothing is recorded", path)
		}
	}
	return nil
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

// runKEV3Reconcile resolves attempted keys with no absence row by HEAD alone; it never sends a DELETE. It reads only
// bucket stoarama on the endpoint every unresolved attempt's custody was recorded on (any other attempt refuses the
// run), and each batch runs under the same #797 drained fence and 0333 locks as the wire, so it never races a live
// retire. An exact HTTP 404 records that attempt absent (with --apply); any other answer leaves it held. It writes
// --out/reconcile.tsv.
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
	if st.bucket != "stoarama" {
		return fmt.Errorf("R2_BUCKET %q: reconcile reads only bucket stoarama", st.bucket)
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
	for _, a := range unresolved {
		if a.Endpoint != st.endpointSHA {
			return fmt.Errorf("KE key %s was attempted under custody recorded on another endpoint: nothing is reconciled", a.Key)
		}
	}
	if err := os.Mkdir(*outDir, 0o755); err != nil {
		return err
	}
	var report strings.Builder
	found := 0
	for start := 0; start < len(unresolved); start += keV3BatchSize {
		batch := unresolved[start:min(start+keV3BatchSize, len(unresolved))]
		// Each batch holds the #797 locks and the day lane only within the wire's own clock: a stalled HEAD cannot keep them.
		bctx, cancel := context.WithTimeout(ctx, wireDeleteTimeout)
		err := pgx.BeginTxFunc(bctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			ctx := bctx
			keys, runs := make([]string, len(batch)), make([]string, len(batch))
			for i, a := range batch {
				keys[i], runs[i] = a.Key, a.Run
			}
			if err := r2PruneCheckWireFence(ctx, tx, "stoarama", st.endpointSHA, st.opened, keys); err != nil {
				return err
			}
			var ok bool
			if err := tx.QueryRow(ctx, "SELECT ke_v3_wire_locks($1)", keys).Scan(&ok); err != nil || !ok {
				return fmt.Errorf("KE V3 reconcile blocked: a loader, the NAS day lane or a key lock is busy (%v)", err)
			}
			again, err := keV3Unresolved(ctx, tx)
			if err != nil {
				return err
			}
			still := map[keV3Attempt]bool{}
			for _, a := range again {
				still[a] = true
			}
			var absentKeys, absentRuns []string
			for _, a := range batch {
				if !still[a] {
					return fmt.Errorf("KE key %s was resolved by another run meanwhile: run reconcile again", a.Key)
				}
				status, _, _, _, err := st.headExact(ctx, a.Key)
				if err == nil && status == http.StatusNotFound {
					absentKeys, absentRuns = append(absentKeys, a.Key), append(absentRuns, a.Run)
				}
				fmt.Fprintf(&report, "%s\t%d\t%v\n", a.line(), status, err)
			}
			found += len(absentKeys)
			if !*apply || len(absentKeys) == 0 {
				return nil
			}
			return keV3Absent(ctx, tx, absentKeys, absentRuns, st.endpointSHA)
		})
		cancel()
		if err != nil {
			return err
		}
	}
	fmt.Printf("unresolved %d, exact 404 %d, recorded %v\n", len(unresolved), found, *apply && found > 0)
	return os.WriteFile(filepath.Join(*outDir, "reconcile.tsv"), []byte(report.String()), 0o444)
}
