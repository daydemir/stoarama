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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// keV3RecordMax bounds one recorded receipt: --apply takes every member's exact key lock in one transaction.
// Matches keV3SQLBound (1000) after migrations 0344/0345 batched retired_plan_set and deduplicated no_live_window.
const keV3RecordMax = 1000

// keV3RecordLockedTest, set only by tests, runs inside the record's locked transaction before its evidence re-check.
var keV3RecordLockedTest func(context.Context, pgx.Tx) error

// keV3RecordInsertedTest, set only by tests, runs right after the record statement, before its committed readback.
var keV3RecordInsertedTest func(context.Context, pgx.Tx) error

// keV3Querier is a connection or a transaction.
type keV3Querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// keV3Refusals is why each member may not enter custody now, by key: already in custody, a K row no rule supersedes
// under the record's classes (keV3KHeld), served by the pinned generation, or the live refusal under the record's
// classes (ke_v3_refusals_under: each reason a class would waive is set aside). It fills each member's identity from
// the live catalog first.
func keV3Refusals(ctx context.Context, q keV3Querier, members []keV3Custody, k map[string][]keV3KRow, served map[string]bool,
	classes keV3Classes, endpoint string) (map[string]string, error) {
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
	// A ke_raw K row is superseded only for a key the record's v3_transfer class moves (its candidate).
	moving := map[string]bool{}
	if classes.has(keV3Transfer) {
		rows, err = q.Query(ctx, `SELECT DISTINCT k FROM ke_v3_class_candidates(ARRAY['v3_transfer']::text[]::ke_v3_waiver_class[],
 $1::text[], $2::bigint[], $3::text[]::date[], $4::text[]::date[], $5::bigint[], $6::text[], $7)`,
			append(keV3ClassArgs(members), endpoint)...)
		if err != nil {
			return nil, err
		}
		moved, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		for _, key := range moved {
			moving[key] = true
		}
	}
	for _, m := range members {
		switch source := keV3KHeld(k[m.Key], m, classes.has(keV3NotLiveServed), moving[m.Key]); {
		case why[m.Key] != "":
		case source != "":
			why[m.Key] = "in_k:" + source
		case served[m.Key]:
			why[m.Key] = keV3ServedPinned
		}
	}
	rows, err = q.Query(ctx, `SELECT k, why FROM ke_v3_refusals_under($1::ke_v3_waiver_class[], $2::text[], $3::bigint[],
 $4::text[]::date[], $5::text[]::date[], $6::bigint[], $7::text[], $8) WHERE why IS NOT NULL`,
		append(append([]any{classes.sql()}, keV3ClassArgs(members)...), endpoint)...)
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

// keV3ServedPinned is the refusal of a key the pinned generation's registry names (phase2b-design-v3.7 §What stays 1).
const keV3ServedPinned = "served_pinned_generation"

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

// keV3ClassArgs are keV3Identities plus each member's ETag, as ke_v3_class_candidates takes them (before the endpoint).
func keV3ClassArgs(members []keV3Custody) []any {
	etags := make([]string, len(members))
	for i, m := range members {
		etags[i] = m.ETag
	}
	return append(keV3Identities(members), etags)
}

// keV3SkipFilter keeps the (class, reason) rows that release a wire hold: not_live_served's page_link,
// owner_keep_prefix's prefix, and v3_transfer's survivor reservation (keV3Skip).
const keV3SkipFilter = `(class::text, reason::text) IN (('not_live_served', 'page_link'), ('owner_keep_prefix', 'owner_keep_prefix'),
 ('v3_transfer', 'survivor_reservation'))`

// keV3RecordSkips is the record's skip judge: under ke_v3_wire_locks and frozen (the apply's check that the freeze
// names the tuple this run read), the holds the record's own class candidates release (the waivers its statement will
// write, which the seal re-judges live).
func keV3RecordSkips(members []keV3Custody, classes keV3Classes, endpoint string, frozen func(context.Context, pgx.Tx) error) wireSkips {
	return func(ctx context.Context, tx pgx.Tx) (keV3Skip, error) {
		keys := make([]string, len(members))
		for i, m := range members {
			keys[i] = m.Key
		}
		if err := keV3WireLocks(ctx, tx, keys); err != nil {
			return keV3Skip{}, err
		}
		if err := frozen(ctx, tx); err != nil {
			return keV3Skip{}, err
		}
		rows, err := tx.Query(ctx, `SELECT DISTINCT k, class::text FROM ke_v3_class_candidates($1::ke_v3_waiver_class[], $2::text[],
 $3::bigint[], $4::text[]::date[], $5::text[]::date[], $6::bigint[], $7::text[], $8) WHERE `+keV3SkipFilter,
			append(append([]any{classes.sql()}, keV3ClassArgs(members)...), endpoint)...)
		if err != nil {
			return keV3Skip{}, wireRefusal("KE V3 class candidates unavailable", err)
		}
		return keV3SkipsOf(rows)
	}
}

// keV3Evidence reports what the record's statement would waive, from the same SQL judge (ke_v3_class_candidates):
// waived.tsv (key, size, class, reason, source id, unit attempt, kind, evidence) for the eligible keys, held.tsv (key,
// size, unit, cause) for each day unit nas_terminal cannot waive, and each eligible waived key's classes.
func keV3Evidence(ctx context.Context, q keV3Querier, members []keV3Custody, why map[string]string, classes keV3Classes,
	endpoint string) (waived, held string, waivedBy map[string][]string, err error) {
	size := map[string]int64{}
	for _, m := range members {
		size[m.Key] = m.Size
	}
	rows, err := q.Query(ctx, `SELECT e.k, e.class::text, e.reason::text, e.source_id, coalesce(e.attempt, 0), coalesce(e.kind::text, ''),
 e.evidence_sha256 FROM ke_v3_class_candidates($1::ke_v3_waiver_class[], $2::text[], $3::bigint[], $4::text[]::date[],
 $5::text[]::date[], $6::bigint[], $7::text[], $8) e ORDER BY e.k COLLATE "C", e.reason, e.source_id, e.class`,
		append(append([]any{classes.sql()}, keV3ClassArgs(members)...), endpoint)...)
	if err != nil {
		return "", "", nil, err
	}
	var w, h strings.Builder
	waivedBy = map[string][]string{}
	for rows.Next() {
		var key, class, reason, kind, evidence string
		var source int64
		var attempt int
		if err := rows.Scan(&key, &class, &reason, &source, &attempt, &kind, &evidence); err != nil {
			return "", "", nil, err
		}
		if why[key] != "" {
			continue
		}
		fmt.Fprintf(&w, "%s\t%d\t%s\t%s\t%d\t%d\t%s\t%s\n", key, size[key], class, reason, source, attempt, kind, evidence)
		if !slices.Contains(waivedBy[key], class) {
			waivedBy[key] = append(waivedBy[key], class)
		}
	}
	if err := rows.Err(); err != nil {
		return "", "", nil, err
	}
	rows, err = q.Query(ctx, `SELECT e.k, e.unit_id, e.cause::text
 FROM ke_v3_nas_terminal_evidence($1::text[], $2::bigint[], $3::text[]::date[], $4::text[]::date[], $5::bigint[]) e
 WHERE e.cause IS NOT NULL ORDER BY e.k COLLATE "C", e.unit_id`, keV3Identities(members)...)
	if err != nil {
		return "", "", nil, err
	}
	for rows.Next() {
		var key, cause string
		var unit int64
		if err := rows.Scan(&key, &unit, &cause); err != nil {
			return "", "", nil, err
		}
		fmt.Fprintf(&h, "%s\t%d\t%d\t%s\n", key, size[key], unit, cause)
	}
	return w.String(), h.String(), waivedBy, rows.Err()
}

// keV3RecordCap refuses a gate of n keys that one receipt cannot record, before any database or wire call.
func keV3RecordCap(n int) error {
	if n > keV3RecordMax {
		return fmt.Errorf("gate has %d keys: record at most %d per receipt", n, keV3RecordMax)
	}
	return nil
}

// runKEV3Record seals one verified V3 batch as custody. The gate must be within the reviewed --gate-max-age. The dry
// run (the default) reports on the live catalog. --apply does it again inside one transaction under the #797 drained
// fence and 0333's loader, NAS day-lane and key locks: the gate is still fresh, every input file still hashes to what
// was read, no copier may still write a key, and no answer moved; then it records the eligible keys in one receipt. Either way it writes, in --out:
// refused.tsv, eligible.tsv (key, size, ETag: the next retire gate's manifest), waived.tsv and held.tsv (each day
// unit's nas_terminal evidence), unresolved.tsv and summary.json, and on --apply custody-exclude.txt (every custody
// key, for the next copier run). --supersede class[,class...] (0334/0337: nas_terminal, not_live_served,
// owner_keep_prefix, v3_transfer, twin_ke_receipt, retired_plan_ref, ke_cover_transfer, no_catalog_identity,
// multi_stream_identity) sets aside each reason a class's live predicate waives and writes every waiver, each
// v3_transfer member's custody transfer, each ke_cover_transfer member's cover transfers and each
// multi_stream_identity member's source tuples, in the record's one statement; the database re-judges and seals them.
//
//	r2prune ke-v3-record --gate G [--stat-gate T] --ke-manifest M --ke-manifest-sha256 S --fresh-listing F \
//	                     --copier-root C --keep K... --gate-max-age D --out O [--supersede C[,C...]] [--apply]
//
// --gate is a v3verify --md5 receipt (the historic md5 proof) or a v3verify stat receipt (name_size: the exact NFD
// name and size on V3, no content read). A name_size record binds that one receipt: --stat-gate, when given, must be the
// same directory. An md5 record needs its own later stat receipt, as before.
//
// The served set is the pinned generation's registry (keV3ReadRegistry). --apply requires, under the locks, the
// publication freeze to name that generation at the current.json ETag this run read (keV3Frozen), and current.json
// unchanged.
func runKEV3Record(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ke-v3-record", flag.ExitOnError)
	gateDir := fs.String("gate", "", "v3verify receipt directory: a --md5 receipt (md5 proof) or stat receipt (name_size)")
	statDir := fs.String("stat-gate", "", "v3verify stat receipt directory over the same keys, within --gate-max-age (default: --gate itself, name_size only)")
	kePath := fs.String("ke-manifest", "", "the KE copy manifest, key<TAB>size")
	keSHA := fs.String("ke-manifest-sha256", "", "reviewed SHA-256 of --ke-manifest")
	freshPath := fs.String("fresh-listing", "", "r2prune list snapshot taken after the copy")
	root := fs.String("copier-root", "", "directory holding every v3copy ledger (ledger-*)")
	outDir := fs.String("out", "", "new report directory")
	apply := fs.Bool("apply", false, "record the eligible keys (default: report only)")
	skipCustodyExclude := fs.Bool("skip-custody-exclude", false, "with --apply: skip downloading the full ke_v3_custody table and writing custody-exclude.txt")
	expect := fs.String("expect-eligible-sha256", "", "with --apply: SHA-256 of the reviewed dry run's eligible.tsv; the apply records exactly that set or nothing")
	expectEvidence := fs.String("expect-evidence-sha256", "", "with --apply: SHA-256 of the reviewed dry run's waived.tsv followed by its transfers.tsv; the apply seals exactly that evidence or nothing")
	supersedeName := fs.String("supersede", "", "waiver classes to apply, comma-separated: "+strings.Join(keV3ClassNames[:], ", ")+" (default: none)")
	maxAge := fs.Duration("gate-max-age", 0, "the reviewed oldest gate this record accepts (at most "+keV3GateMaxAge.String()+")")
	var keepPaths multiFlag
	fs.Var(&keepPaths, "keep", "K roster JSONL (repeatable); a key is refused unless a rule supersedes each of its rows")
	fs.Parse(args)
	if *gateDir == "" || *kePath == "" || *keSHA == "" || *freshPath == "" || *root == "" ||
		*outDir == "" || len(keepPaths) == 0 {
		return errors.New("--gate, --ke-manifest, --ke-manifest-sha256, --fresh-listing, --copier-root, --keep and --out are required")
	}
	if *apply != (*expect != "") || *apply != (*expectEvidence != "") {
		return errors.New("--apply, --expect-eligible-sha256 and --expect-evidence-sha256 come together: an apply records exactly a reviewed dry run's eligible.tsv, waived.tsv and transfers.tsv")
	}
	classes, err := parseKEV3Classes(*supersedeName)
	if err != nil {
		return err
	}
	in := newInputSet()
	read := func(_, path string) (sourceFile, error) { return in.file(path) }
	if err := keV3MaxAge(*maxAge); err != nil {
		return err
	}
	gate, err := readKEV3Gate(read, *gateDir, *statDir)
	if err != nil {
		return err
	}
	// A name_size record binds one receipt: the gate directory is its own stat refresh, and a separate --stat-gate must
	// name that same receipt, never a second walk.
	if gate.Proof == keV3ProofNameSize && gate.StatReceiptSHA != gate.ReceiptSHA {
		return errors.New("a name_size record takes one receipt: --gate is its own stat, so a separate --stat-gate must be that same directory")
	}
	if err := keV3Fresh(gate, *maxAge); err != nil {
		return err
	}
	if err := keV3RecordCap(len(gate.Members)); err != nil {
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
	busy, err := keV3Copying(*root)
	if err != nil {
		return err
	}
	if err := keV3NotCopying(gate.Members, busy); err != nil {
		return err
	}
	k, err := keV3KRows(read, keepPaths)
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
	endpointSHA := st.endpointSHA
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 record: database unavailable")
	}
	defer conn.Close(context.Background())
	if err := os.Mkdir(*outDir, 0o755); err != nil {
		return err
	}
	why, err := keV3Refusals(ctx, conn, gate.Members, k, reg.Keys, classes, endpointSHA)
	if err != nil {
		return err
	}
	waived, held, waivedBy, err := keV3Evidence(ctx, conn, gate.Members, why, classes, endpointSHA)
	if err != nil {
		return err
	}
	var eligible []keV3Custody
	for _, m := range gate.Members {
		if why[m.Key] == "" {
			eligible = append(eligible, m)
		}
	}
	if got := sha256Hex([]byte(keV3EligibleTSV(eligible))); *apply && got != *expect {
		return fmt.Errorf("eligible set %s is not the reviewed %s: nothing is recorded", got, *expect)
	}
	plan, err := keV3TransferPlan(ctx, conn, eligible, waivedBy, endpointSHA)
	if err != nil {
		return err
	}
	if got := sha256Hex([]byte(waived + plan)); *apply && got != *expectEvidence {
		return fmt.Errorf("waiver and transfer evidence %s is not the reviewed %s: nothing is recorded", got, *expectEvidence)
	}
	// The dry run runs the apply's wire fence too, in a transaction it always rolls back, so a dry run that passes means
	// the apply's fence can pass once the freeze is in (on Dec 6 the dry run skipped it and the apply refused after
	// 69 s). It takes the same NOWAIT locks as the apply, only for the fence's own statements. The freeze tuple is the
	// one part it leaves to the apply: the runbook takes the dry run before freezing, so a refusal surfaces while GSS
	// still publishes. A refusal still writes every report; summary.json names it and the run exits non-zero.
	var dryFence error
	if !*apply && len(eligible) > 0 {
		dryFence = keV3DryFence(ctx, eligible, classes, endpointSHA, st.opened)
	}
	custody := []string(nil)
	applied := false
	var sealed, transfers, covers, identities int64
	var sealedSHA string
	if *apply && len(eligible) > 0 {
		err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			if err := keV3RecordFence(ctx, tx, eligible, classes, endpointSHA, st.opened, func(ctx context.Context, tx pgx.Tx) error {
				return keV3Frozen(ctx, tx, reg)
			}); err != nil {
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
			moved, err := keV3Refusals(ctx, tx, again, k, reg.Keys, classes, endpointSHA)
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
			locked, _, _, err := keV3Evidence(ctx, tx, again, moved, classes, endpointSHA)
			if err != nil {
				return err
			}
			if locked != waived {
				return errors.New("KE V3 waiver evidence moved under the record locks: nothing is recorded, run it again")
			}
			if again, err := keV3TransferPlan(ctx, tx, eligible, waivedBy, endpointSHA); err != nil || again != plan {
				return errors.Join(err, errors.New("KE V3 transfer plan moved under the record locks: nothing is recorded, run it again"))
			}
			if err := recordKEV3Receipt(ctx, tx, keV3Receipt{EndpointSHA: endpointSHA, KEManifestSHA: ke.sha,
				ManifestSHA: gate.ManifestSHA, WalkSHA: gate.WalkSHA, WalkerSHA: gate.WalkerSHA, ReceiptSHA: gate.ReceiptSHA,
				VerifiedAt: gate.VerifiedAt, StatReceiptSHA: gate.StatReceiptSHA, StatWalkSHA: gate.StatWalkSHA,
				StatVerifiedAt: gate.StatVerifiedAt, Members: eligible, Classes: classes, Proof: gate.Proof}); err != nil {
				return err
			}
			if keV3RecordInsertedTest != nil {
				if err := keV3RecordInsertedTest(ctx, tx); err != nil {
					return err
				}
			}
			if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM ke_v3_survivor_transfers t JOIN ke_v3_receipts x ON x.id = t.receipt_id
  WHERE x.members_sha256 = $1),
 (SELECT count(*) FROM ke_v3_cover_transfers t JOIN ke_v3_custody c ON c.id = t.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id
  WHERE x.members_sha256 = $1),
 (SELECT count(*) FROM ke_v3_custody_identities i JOIN ke_v3_custody c ON c.id = i.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id
  WHERE x.members_sha256 = $1)`, keV3MembersSHA(eligible)).Scan(&transfers, &covers, &identities); err != nil {
				return err
			}
			if committed, err := keV3CommittedTransfers(ctx, tx, keV3MembersSHA(eligible)); err != nil || committed != plan {
				return errors.Join(err, errors.New("KE V3 receipt's committed transfers are not the reviewed transfers.tsv: nothing is recorded"))
			}
			if err := tx.QueryRow(ctx, `SELECT waivers, waivers_sha256 FROM ke_v3_receipts WHERE members_sha256 = $1`,
				keV3MembersSHA(eligible)).Scan(&sealed, &sealedSHA); err != nil {
				return err
			}
			if sealed != int64(strings.Count(waived, "\n")) {
				return fmt.Errorf("KE V3 receipt sealed %d waivers, the report has %d: nothing is recorded", sealed, strings.Count(waived, "\n"))
			}
			// The statement judged the candidates once more; what it committed must be the reviewed waived.tsv byte
			// for byte, not only its count (review5-codex 3).
			if committed, err := keV3CommittedWaivers(ctx, tx, keV3MembersSHA(eligible)); err != nil || committed != waived {
				return errors.Join(err, errors.New("KE V3 receipt's committed waivers are not the reviewed waived.tsv: nothing is recorded"))
			}
			if !*skipCustodyExclude {
				rows, err := tx.Query(ctx, `SELECT object_key FROM ke_v3_custody ORDER BY object_key COLLATE "C"`)
				if err != nil {
					return err
				}
				custody, err = pgx.CollectRows(rows, pgx.RowTo[string])
				if err != nil {
					return err
				}
			}
			applied = true
			return nil
		})
		if err != nil {
			return err
		}
	}
	unresolved, err := keV3Unresolved(ctx, conn)
	if err != nil {
		return err
	}
	var refused strings.Builder
	reasons := map[string]int{}
	waivedKeys, waivedBytes := map[string]int{}, map[string]int64{}
	var bytes int64
	for _, m := range gate.Members {
		if r := why[m.Key]; r != "" {
			reasons[r]++
			fmt.Fprintf(&refused, "%s\t%d\t%s\n", m.Key, m.Size, r)
			continue
		}
		bytes += m.Size
		for _, class := range waivedBy[m.Key] {
			waivedKeys[class]++
			waivedBytes[class] += m.Size
		}
	}
	files := map[string]string{"refused.tsv": refused.String(), "eligible.tsv": keV3EligibleTSV(eligible),
		"unresolved.tsv": keV3AttemptLines(unresolved), "waived.tsv": waived, "transfers.tsv": plan, "held.tsv": held, "rehash.tsv": keV3Rehash(gate.Rehash)}
	if custody != nil {
		files["custody-exclude.txt"] = keV3Lines(custody)
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(*outDir, name), []byte(body), 0o444); err != nil {
			return err
		}
	}
	summary := map[string]any{"gate_receipt_sha256": gate.ReceiptSHA, "manifest_sha256": gate.ManifestSHA,
		"gate_verified_at": gate.VerifiedAt.Format(time.RFC3339), "proof_kind": gate.Proof.String(),
		"stat_receipt_sha256": gate.StatReceiptSHA,
		"stat_walk_sha256":    gate.StatWalkSHA, "stat_verified_at": gate.StatVerifiedAt.Format(time.RFC3339),
		"rehash_keys": len(gate.Rehash), "ke_manifest_sha256": ke.sha,
		"fresh_listing_sha256": fresh.sha, "endpoint_sha256": endpointSHA, "gate_keys": len(gate.Members),
		"eligible_keys": len(eligible), "eligible_bytes": bytes, "eligible_members_sha256": keV3MembersSHA(eligible),
		"refused": reasons, "supersede": classes.String(), "evidence_sha256": sha256Hex([]byte(waived + plan)), "waived_keys": waivedKeys, "waived_bytes": waivedBytes,
		"unresolved_attempts": len(unresolved), "applied": applied, "custody_keys": len(custody),
		"sealed_waivers": sealed, "sealed_waivers_sha256": sealedSHA, "custody_transfers": transfers,
		"cover_transfers": covers, "sealed_identity_tuples": identities,
		"registry_live": reg.Live, "registry_current_etag": reg.ETag, "registry_keys": len(reg.Keys)}
	if !*apply && len(eligible) > 0 {
		summary["dry_fence"] = keV3DryFenceVerdict(dryFence)
	}
	b, _ := json.MarshalIndent(summary, "", " ")
	fmt.Println(string(b))
	if err := os.WriteFile(filepath.Join(*outDir, "summary.json"), append(b, '\n'), 0o444); err != nil {
		return err
	}
	if dryFence != nil {
		return fmt.Errorf("KE V3 dry run: the apply's wire fence refuses (reports are in %s): %w", *outDir, dryFence)
	}
	return nil
}

// keV3TransferPlan is transfers.tsv: every row the record statement would write into ke_v3_survivor_transfers (each
// v3_transfer member's predecessor reservation) and ke_v3_cover_transfers (each ke_cover_transfer member's NAS
// survivor rows and stitched receipts), one line per row, byte-sorted. keV3CommittedTransfers reads the same lines
// back from what a receipt committed.
func keV3TransferPlan(ctx context.Context, q keV3Querier, eligible []keV3Custody, waivedBy map[string][]string, endpoint string) (string, error) {
	var moving, covered []string
	for _, m := range eligible {
		if slices.Contains(waivedBy[m.Key], keV3Transfer.String()) {
			moving = append(moving, m.Key)
		}
		if slices.Contains(waivedBy[m.Key], keV3KECoverTransfer.String()) {
			covered = append(covered, m.Key)
		}
	}
	return keV3TransferLines(ctx, q, `WITH m AS (SELECT * FROM unnest($1::text[],$2::bigint[],$3::text[],$4::text[],$5::bigint[],$6::text[])
  u(k,s,f,l,sz,e))
 SELECT m.k||E'\tv3_transfer\t'||coalesce(ke_v3_predecessor(m.k,m.sz,m.e,$7,m.s,m.f::date,m.l::date)::text,'none')
  FROM m WHERE m.k = ANY($8)
 UNION ALL SELECT s.object_key||E'\tke_cover_transfer\tsurvivor\t'||s.load_id||','||s.output_id||','||s.clip_id
  FROM nas_cleanup_ke_survivors s WHERE s.object_key = ANY($9)
 UNION ALL SELECT x.object_key||E'\tke_cover_transfer\treceipt\t'||x.id FROM nas_cleanup_ke_receipts x
  WHERE x.object_key = ANY($9) AND ke_v3_stitched(x)`, append(keV3ClassArgs(eligible), endpoint, moving, covered)...)
}

// keV3CommittedWaivers is waived.tsv read back from the waivers a receipt committed, in keV3Evidence's line format
// and order.
func keV3CommittedWaivers(ctx context.Context, q keV3Querier, members string) (string, error) {
	rows, err := q.Query(ctx, `SELECT c.object_key, c.size_bytes, w.class::text, w.reason::text, w.source_id, coalesce(w.attempt, 0),
 coalesce(w.kind::text, ''), w.evidence_sha256 FROM ke_v3_waivers w JOIN ke_v3_custody c ON c.id = w.custody_id
 JOIN ke_v3_receipts x ON x.id = c.receipt_id WHERE x.members_sha256 = $1
 ORDER BY c.object_key COLLATE "C", w.reason, w.source_id, w.class`, members)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	var key, class, reason, kind, evidence string
	var size, source int64
	var attempt int
	_, err = pgx.ForEachRow(rows, []any{&key, &size, &class, &reason, &source, &attempt, &kind, &evidence}, func() error {
		fmt.Fprintf(&b, "%s\t%d\t%s\t%s\t%d\t%d\t%s\t%s\n", key, size, class, reason, source, attempt, kind, evidence)
		return nil
	})
	return b.String(), err
}

func keV3CommittedTransfers(ctx context.Context, q keV3Querier, members string) (string, error) {
	return keV3TransferLines(ctx, q, `SELECT c.object_key||E'\tv3_transfer\t'||t.predecessor_id FROM ke_v3_survivor_transfers t
  JOIN ke_v3_custody c ON c.id = t.custody_id JOIN ke_v3_receipts x ON x.id = t.receipt_id WHERE x.members_sha256 = $1
 UNION ALL SELECT c.object_key||CASE WHEN t.receipt_id IS NULL
  THEN E'\tke_cover_transfer\tsurvivor\t'||t.survivor_load_id||','||t.survivor_output_id||','||t.survivor_clip_id ELSE E'\tke_cover_transfer\treceipt\t'||t.receipt_id END
  FROM ke_v3_cover_transfers t JOIN ke_v3_custody c ON c.id = t.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id
  WHERE x.members_sha256 = $1`, members)
}

func keV3TransferLines(ctx context.Context, q keV3Querier, sql string, args ...any) (string, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return "", err
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", err
	}
	slices.Sort(lines)
	return keV3Lines(lines), nil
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

// keV3Rehash is rehash.tsv: each gate member dropped from the wave (key, size, why), for the next walker v3 MD5 walk.
func keV3Rehash(drops []keV3Drop) string {
	var b strings.Builder
	for _, d := range drops {
		fmt.Fprintf(&b, "%s\t%d\t%s\n", d.Key, d.Size, d.Why)
	}
	return b.String()
}

func keV3Lines(lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	return strings.Join(lines, "\n") + "\n"
}

// runKEV3Reconcile resolves attempted keys with no absence row by HEAD alone; it never sends a DELETE. It reads only
// bucket stoarama on the endpoint every unresolved attempt's custody was recorded on (any other attempt refuses the
// run), and each batch runs under the same #797 drained fence, 0333 locks and freeze rows as the wire (its keys' live
// waivers release the same holds), so it never races a live retire. An exact HTTP 404 records that attempt absent (with --apply); any other answer leaves it held. It writes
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
			if err := r2PruneCheckWireFence(ctx, tx, "stoarama", st.endpointSHA, st.opened, keys,
				keV3LiveSkips(keys, keV3FreezeHeld)); err != nil {
				return err
			}
			again, err := keV3Unresolved(ctx, tx)
			if err != nil {
				return err
			}
			still := map[keV3Attempt]bool{}
			for _, a := range again {
				still[a] = true
			}
			for _, a := range batch {
				if !still[a] {
					return fmt.Errorf("KE key %s was resolved by another run meanwhile: run reconcile again", a.Key)
				}
			}
			results := st.headStatuses(ctx, keys)
			var absentKeys, absentRuns []string
			for i, a := range batch {
				r := results[i]
				if r.err == nil && r.status == http.StatusNotFound {
					absentKeys, absentRuns = append(absentKeys, a.Key), append(absentRuns, a.Run)
				}
				var note string
				if r.err != nil {
					note = wireNote("head", r.err)
				}
				fmt.Fprintf(&report, "%s\t%d\t%s\n", a.line(), r.status, note)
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

// keV3RecordFence is record's wire fence over the eligible keys (at most keV3RecordMax), the same check for --apply
// and the dry run, inside the wire's own clock.
func keV3RecordFence(ctx context.Context, tx pgx.Tx, eligible []keV3Custody, classes keV3Classes, endpoint string,
	opened time.Time, frozen func(context.Context, pgx.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, wireDeleteTimeout)
	defer cancel()
	// The server bounds each of the fence's statements by the wire's clock too, so a client that gives up can't leave
	// a query holding the fence's locks. SET LOCAL reverts at commit or rollback, but on --apply it would also bound
	// every later statement of the record transaction, so the run's own setting is restored as soon as the fence
	// passes; a fence that refuses needs no restore (the transaction ends).
	var saved string
	if err := tx.QueryRow(ctx, "SELECT current_setting('statement_timeout')").Scan(&saved); err != nil {
		return wireRefusal("KE V3 record fence: statement budget unavailable", err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", wireDeleteTimeout.Milliseconds())); err != nil {
		return wireRefusal("KE V3 record fence: statement budget unavailable", err)
	}
	keys := make([]string, len(eligible))
	for i, m := range eligible {
		keys[i] = m.Key
	}
	if err := r2PruneCheckWireFence(ctx, tx, "stoarama", endpoint, opened, keys,
		keV3RecordSkips(eligible, classes, endpoint, frozen)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SELECT set_config('statement_timeout', $1, true)", saved); err != nil {
		return wireRefusal("KE V3 record fence: statement budget not restored", err)
	}
	return nil
}

// keV3DryFenceClock bounds the dry run's whole connection: connect, BEGIN, the fence and its rollback. It is the
// wire's clock plus slack, so the client normally gives up only after the server's own bounds ended every wait.
const keV3DryFenceClock = wireDeleteTimeout + 10*time.Second

// keV3DryFenceRollbackTimeout bounds the dry run's rollback after the fence: the run's own clock may already be spent
// when the fence ends, and the rollback is the proof that no lock outlives the call.
const keV3DryFenceRollbackTimeout = 5 * time.Second

// keV3DryFenceBrokenTest, set only by tests, runs right after the dry fence's own fence returns, before its rollback.
var keV3DryFenceBrokenTest func(*pgx.Conn)

// keV3DryFence runs keV3RecordFence, all but the freeze tuple (keV3FreezeAtApply), in a read-write transaction (FOR
// SHARE needs one, whatever the session default) that is always rolled back: it writes nothing. It opens its own
// connection, as runKEV3Record and r2PruneLiveWireWith do, so a client deadline (pgx closes its connection on one)
// can't break the record run's main connection, and the run still writes its reports.
//
// It leaves no lock once it returns on any path. The server holds every bound worth holding (statement_timeout,
// lock_timeout, transaction_timeout and idle_in_transaction_session_timeout on the connection's startup parameters),
// so a lock wait it takes always ends server-side first. keV3RecordFence's own client clock is the same 30 s as the
// server's statement_timeout, so a slow statement that is not a lock wait may end on the client clock first: that is
// a normal end, not a rare backstop, and it takes the terminate path below. The rollback runs under its own bounded
// clock; when it cannot be confirmed (a dropped transport) every lock may still be held, so the backend is terminated
// and its disappearance from pg_stat_activity is proved before the refusal is returned.
func keV3DryFence(ctx context.Context, eligible []keV3Custody, classes keV3Classes, endpoint string, opened time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, keV3DryFenceClock)
	defer cancel()
	cfg, err := pgx.ParseConfig("")
	if err != nil {
		return wireRefusal("KE V3 dry-run fence: connection settings unavailable", err)
	}
	// No statement of the dry run may outlive its wait, so none can still hold a lock after it.
	cfg.RuntimeParams["statement_timeout"] = strconv.FormatInt(wireDeleteTimeout.Milliseconds(), 10)
	cfg.RuntimeParams["lock_timeout"] = "2000"
	// transaction_timeout needs PostgreSQL 17+: an older server refuses every dry-run connect with 42704 (unrecognized
	// configuration parameter), which fails closed: no dry run passes there at all.
	cfg.RuntimeParams["transaction_timeout"] = strconv.FormatInt((wireDeleteTimeout + 5*time.Second).Milliseconds(), 10)
	cfg.RuntimeParams["idle_in_transaction_session_timeout"] = strconv.FormatInt((wireDeleteTimeout + 5*time.Second).Milliseconds(), 10)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return wireRefusal("KE V3 dry-run fence: database unavailable", err)
	}
	pid := conn.PgConn().PID()
	defer conn.Close(context.Background())
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite})
	if err != nil {
		return wireRefusal("KE V3 dry-run fence: transaction unavailable", err)
	}
	err = keV3RecordFence(ctx, tx, eligible, classes, endpoint, opened, keV3FreezeAtApply)
	if hook := keV3DryFenceBrokenTest; hook != nil {
		hook(conn)
	}
	rbCtx, rbCancel := context.WithTimeout(context.Background(), keV3DryFenceRollbackTimeout)
	rbErr := tx.Rollback(rbCtx)
	rbCancel()
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) && rbErr == nil {
		return err
	}
	// Either the fence ended on a context end (a wait may first have been cancelled client-side) or the rollback could
	// not be confirmed (a dropped transport): no lock this run took may outlive it, so the backend goes and its
	// absence is proved.
	if err == nil {
		err = wireRefusal("KE V3 dry-run fence: transaction rollback failed", rbErr)
	} else if rbErr != nil {
		// The original refusal stays first, so errors.Is still sees its context end.
		err = fmt.Errorf("%w (%s)", err, wireNote("rollback", rbErr))
	}
	if cleanup := keV3TerminateBackend(pid); cleanup != nil {
		err = fmt.Errorf("%w (backend %d: %s)", err, pid, wireRefusal("cleanup failed", cleanup))
	}
	return err
}

// wireCause reduces a driver or S3 error to the cause wireRefusal names, parenthesised ("(SQLSTATE x)",
// "(deadline exceeded)" or ""), and never its text.
func wireCause(err error) string {
	return strings.TrimSpace(wireRefusal("", err).Error())
}

// wireNote names a cleanup error's reduced cause after label ("rollback: SQLSTATE x", "rollback: failed"), never the
// driver's text.
func wireNote(label string, err error) string {
	msg := strings.Trim(wireCause(err), "()")
	if msg == "" {
		msg = "failed"
	}
	return label + ": " + msg
}

// wireRefusalOrPass names a refusal that may already be one: a deliberate wireBlocked passes through with msg in
// front, and only anything else (a driver or S3 error) is reduced to its cause.
func wireRefusalOrPass(msg string, err error) error {
	var blocked wireBlocked
	if errors.As(err, &blocked) {
		return wireBlocked{msg: msg + ": " + blocked.msg, cause: blocked.cause}
	}
	return wireRefusal(msg, err)
}

// keV3TerminateBackend ends backend pid on a fresh short connection and waits until it is gone from pg_stat_activity:
// only then is every lock it held released.
func keV3TerminateBackend(pid uint32) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, "SELECT pg_terminate_backend($1)", pid); err != nil {
		return err
	}
	for {
		var gone bool
		if err := conn.QueryRow(ctx, "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1)", pid).Scan(&gone); err != nil {
			return err
		}
		if gone {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("the terminated backend is still in pg_stat_activity")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// keV3DryFenceVerdict is summary.json's dry_fence: "pass", or the refusal the apply would meet.
func keV3DryFenceVerdict(err error) string {
	if err != nil {
		return "refused: " + err.Error()
	}
	return "pass"
}

// keV3FreezeAtApply is the dry run's freeze step: none. The apply checks the freeze tuple under its own locks
// (keV3Frozen), and the dry run comes before the freeze.
func keV3FreezeAtApply(context.Context, pgx.Tx) error { return nil }

// keV3EligibleTSV is eligible.tsv: key, size and ETag of each eligible member, in gate order. --apply records only when
// its SHA-256 is the reviewed --expect-eligible-sha256, so a key refused at apply time refuses the whole record.
func keV3EligibleTSV(eligible []keV3Custody) string {
	var b strings.Builder
	for _, m := range eligible {
		fmt.Fprintf(&b, "%s\t%d\t%s\n", m.Key, m.Size, m.ETag)
	}
	return b.String()
}
