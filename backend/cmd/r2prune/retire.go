package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
)

// retire deletes one reviewed exact key list, with no survivor, under a single
// owner rule named by --basis. It is the same deleter as delete: the same wire
// (the live DB survivor/writer fence and the repair hold), the same refusal
// inputs (K, the delivery roster, the DB protect sets) and the same per-batch
// re-hash of every input.
//
//	r2prune retire --basis outside-keep --list L.tsv --expected-sha256 E \
//	               --fresh-listing S --keep K... --refuse-keys R... --served V \
//	               --roster-release X --db-protect P --allowed-prefix A... \
//	               --ledger G [--limit N]
//
// Owner, Dec 4 2026, verbatim: "keep-20 (For all streams including old) and keep
// everything are the only data that matters", and on deleting every R2 object
// that is not KE, not keep-20 and not used by the live GSS generation or its one
// rollback: "yes delete it". --list is that reviewed subtraction (key<TAB>size).
//
// Every refusal is checked before the first wire call and refuses the whole run:
// a key in K, in --served (the live and rollback registries), on the roster and
// not in --roster-release, held by a DB protect set or owner prefix, or outside
// every --allowed-prefix means the reviewed list is wrong, not that one key
// should be skipped. A key the fresh listing no longer shows at its listed size
// is the only per-key skip.
//
// --basis v3-custody (phase2b-design-v3.7) drops --served, --refuse-keys and
// --roster-release: the one served set is the pinned generation's registry,
// read under the publication freeze. It retires its whole reviewed list or
// nothing: a key that is pinned, re-hashed, or not in the fresh listing at its
// size refuses the run, and --limit is refused. A batch with any failed member
// ends the run.
// Its K rows refuse unless their source's rule supersedes them (keV3KHeld), and
// its DB holds pass over exactly the (set, key) pairs a live class releases.
type retireBasis string

// basisOutsideKeep is the owner's Dec 4 rule above. basisV3Custody retires keep-everything objects that Durham's V3
// holds exactly (lead ruling, Dec 4: "Copy everything to V3 regardless of phase; phases only gate deletes"): --list is
// a subset of the custody's gate manifest, and every batch goes through keV3Store's wire. The gate is a v3verify --md5
// receipt (md5 proof) or a stat receipt (name_size: "just file name + size exact match", Dec 6).
const (
	basisOutsideKeep retireBasis = "outside-keep"
	basisV3Custody   retireBasis = "v3-custody"
)

func parseRetireBasis(s string) (retireBasis, error) {
	switch b := retireBasis(s); b {
	case basisOutsideKeep, basisV3Custody:
		return b, nil
	}
	return "", fmt.Errorf("--basis %q: want %q or %q", s, basisOutsideKeep, basisV3Custody)
}

type retireRow struct {
	Key  string
	Size int64
}

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

// retireHeader is the ledger's first line: what was run, on exactly which bytes.
type retireHeader struct {
	Basis   retireBasis       `json:"basis"`
	Started string            `json:"started"`
	Inputs  map[string]string `json:"inputs"`
	Keys    int               `json:"keys"`
	Bytes   int64             `json:"bytes"`
}

func runRetire(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("retire", flag.ExitOnError)
	basisFlag := fs.String("basis", "", "owner rule this list is retired under: outside-keep")
	listPath := fs.String("list", "", "reviewed exact list, key<TAB>size")
	expected := fs.String("expected-sha256", "", "reviewed SHA-256 of --list")
	freshPath := fs.String("fresh-listing", "", "r2prune list snapshot taken right before this run")
	servedPath := fs.String("served", "", "keys the live and rollback generations serve, one per line")
	releasePath := fs.String("roster-release", "", "roster keys released under live + one rollback, one per line")
	protectPath := fs.String("db-protect", "", "protect.sql export (DB holds, owner prefixes, repair scope)")
	ledgerPath := fs.String("ledger", "", "new ledger JSONL path")
	limit := fs.Int("limit", 0, "delete at most this many keys (0: all), for a canary")
	gateDir := fs.String("gate", "", "v3-custody: the custody's v3verify receipt directory (--md5 or stat); --list is a subset of its manifest.tsv")
	statDir := fs.String("stat-gate", "", "v3-custody: fresh v3verify stat receipt directory, strictly newer than the custody's")
	runID := fs.String("run-id", "", "v3-custody: this run's attempt id")
	root := fs.String("copier-root", "", "v3-custody: directory holding every v3copy ledger (ledger-*)")
	maxAge := fs.Duration("gate-max-age", 0, "v3-custody: the reviewed oldest gate this run accepts (at most "+keV3GateMaxAge.String()+")")
	var keepPaths, refusePaths, allowed multiFlag
	fs.Var(&keepPaths, "keep", "K roster JSONL (repeatable); every key in it is refused (v3-custody: unless its source's rule supersedes it)")
	fs.Var(&refusePaths, "refuse-keys", "outside-keep: live delivery roster (repeatable); refused unless released")
	fs.Var(&allowed, "allowed-prefix", "prefix this run may delete under (repeatable)")
	fs.Parse(args)
	basis, err := parseRetireBasis(*basisFlag)
	if err != nil {
		return err
	}
	if *listPath == "" || *expected == "" || *freshPath == "" || *protectPath == "" || *ledgerPath == "" ||
		len(keepPaths) == 0 || len(allowed) == 0 {
		return errors.New("--list, --expected-sha256, --fresh-listing, --db-protect, --ledger, --keep and --allowed-prefix are required")
	}
	rosterFlags := *servedPath != "" || *releasePath != "" || len(refusePaths) != 0
	if basis == basisV3Custody && rosterFlags {
		return errors.New("--served, --refuse-keys and --roster-release are dropped for --basis v3-custody: the served set is the pinned generation's registry")
	}
	if basis != basisV3Custody && (*servedPath == "" || *releasePath == "" || len(refusePaths) == 0) {
		return errors.New("--served, --refuse-keys and --roster-release are required with --basis outside-keep")
	}
	if *limit < 0 {
		return errors.New("--limit cannot be negative")
	}
	if basis == basisV3Custody && *limit != 0 {
		return errors.New("--limit is refused for --basis v3-custody: it retires its whole reviewed list or nothing")
	}
	v3Flags := 0
	for _, set := range []bool{*gateDir != "", *statDir != "", *runID != "", *root != "", *maxAge != 0} {
		if set {
			v3Flags++
		}
	}
	if (basis == basisV3Custody && v3Flags != 5) || (basis != basisV3Custody && v3Flags != 0) {
		return errors.New("--gate, --stat-gate, --run-id, --copier-root and --gate-max-age are required with --basis v3-custody, and only with it")
	}
	if err := keV3MaxAge(*maxAge); basis == basisV3Custody && err != nil {
		return err
	}
	if basis == basisV3Custody && !keV3RunID.MatchString(*runID) {
		return fmt.Errorf("--run-id %q: want 8-128 of [A-Za-z0-9._:-]", *runID)
	}
	in := newInputSet()
	pins := map[string]string{}     // every input file, re-hashed before each batch
	evidence := map[string]string{} // the live registry the run was judged against: ledger header only, not a file
	read := func(name, path string) (sourceFile, error) {
		f, err := in.file(path)
		if err == nil {
			pins[name+":"+path] = f.sha
		}
		return f, err
	}
	list, err := read("list", *listPath)
	if err != nil {
		return err
	}
	if list.sha != *expected {
		return fmt.Errorf("--list SHA-256 %s is not the reviewed %s", list.sha, *expected)
	}
	var gate keV3Gate
	rows, err := parseRetireList(list)
	if err != nil {
		return err
	}
	if basis == basisV3Custody {
		if gate, err = readKEV3Gate(read, *gateDir, *statDir); err != nil {
			return err
		}
		if err := keV3Fresh(gate, *maxAge); err != nil {
			return err
		}
		// A retire proof is the custody's proof plus a strictly newer matching stat: a name_size receipt recorded with
		// itself as its stat cannot also be the retire gate.
		if gate.StatReceiptSHA == gate.ReceiptSHA {
			return errors.New("--basis v3-custody needs a stat receipt strictly newer than the custody receipt")
		}
		var rehash []keV3Drop
		if rows, rehash, err = keV3GateRows(gate, rows); err != nil {
			return err
		}
		if err := os.WriteFile(*ledgerPath+".rehash.tsv", []byte(keV3Rehash(rehash)), 0o644); err != nil {
			return err
		}
		if len(rehash) > 0 {
			return fmt.Errorf("%d --list keys dropped to the re-hash list: a v3-custody run retires its whole list or nothing", len(rehash))
		}
		busy, err := keV3Copying(*root)
		if err != nil {
			return err
		}
		if err := keV3NotCopying(gate.Members, busy); err != nil {
			return err
		}
	}
	protect, err := read("db_protect", *protectPath)
	if err != nil {
		return err
	}
	r := &rules{Keys: map[string]keyRule{}}
	if err := r.loadDBProtect(protect); err != nil {
		return err
	}
	var kRows map[string][]keV3KRow
	var holds map[string][]string
	if basis == basisV3Custody {
		if kRows, err = keV3KRows(read, keepPaths); err != nil {
			return err
		}
		if holds, err = retireDBHolds(protect); err != nil {
			return err
		}
	} else if err := retireOutsideKeep(read, rows, keepPaths, refusePaths, *servedPath, *releasePath, allowed, protect, r); err != nil {
		return err
	}
	fresh, err := read("fresh_listing", *freshPath)
	if err != nil {
		return err
	}
	want := map[string]bool{}
	for _, row := range rows {
		want[row.Key] = true
	}
	live := map[string]int64{}
	if err := eachSnapshot(fresh.data, func(o object) error {
		if want[o.Key] {
			live[o.Key] = o.Size
		}
		return nil
	}); err != nil {
		return err
	}
	st, err := newObjectStore(r.repairProof)
	if err != nil {
		return err
	}
	pinned := map[string]string{}
	if basis == basisV3Custody {
		live, ok := st.(store)
		if !ok {
			return errors.New("--basis v3-custody needs the live R2 store")
		}
		// The one served set is the pinned generation's registry, under the freeze this run proves first; every batch
		// re-proves the frozen tuple and current.json under the wire's locks.
		reg, err := keV3ReadRegistry(ctx, live.s3, live.bucket)
		if err != nil {
			return err
		}
		keys := make([]string, len(rows))
		for i, row := range rows {
			keys[i] = row.Key
		}
		skip, err := keV3RetireJudge(ctx, reg, keys)
		if err != nil {
			return err
		}
		want := map[string]keV3Custody{}
		for _, m := range gate.Members {
			want[m.Key] = m
		}
		for _, row := range rows {
			if why := keV3RetireRefusal(want[row.Key], allowed, kRows, holds, r, skip); why != "" {
				return fmt.Errorf("reviewed list key %q is protected (%s): the list is wrong, nothing is sent", row.Key, why)
			}
			if reg.Keys[row.Key] {
				pinned[row.Key] = keV3ServedPinned
			}
		}
		evidence["ke-v3-registry-live"], evidence["ke-v3-registry-current-etag"] = reg.Live, reg.ETag
		st = keV3Store{store: live, want: want, gate: gate, maxAge: *maxAge, run: *runID, list: list.sha, reg: reg}
		if n, err := keV3WriteUnresolved(ctx, *ledgerPath+".unresolved.tsv"); err != nil || n > 0 {
			return errors.Join(err, keV3UnresolvedRefusal(n))
		}
	}
	// A v3-custody run retires its whole reviewed list or nothing: a key the pinned generation serves, or one the
	// fresh listing does not show at its size, refuses the run before any send instead of being skipped.
	if basis == basisV3Custody {
		for _, row := range rows {
			if size, ok := live[row.Key]; pinned[row.Key] != "" || !ok || size != row.Size {
				return fmt.Errorf("reviewed list key %q is pinned or not in the fresh listing at its size: a v3-custody run retires its whole list or nothing", row.Key)
			}
		}
	}
	f, err := os.OpenFile(*ledgerPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	var bytes int64
	for _, row := range rows {
		bytes += row.Size
	}
	inputs := maps.Clone(pins)
	maps.Copy(inputs, evidence)
	head, _ := json.Marshal(retireHeader{Basis: basis, Started: clock().UTC().Format("2006-01-02T15:04:05Z"),
		Inputs: inputs, Keys: len(rows), Bytes: bytes})
	w.Write(append(head, '\n'))
	if err := flushSync(w, f); err != nil {
		return err
	}
	record := func(out []ledgerRow) error {
		at := clock().UTC().Format("2006-01-02T15:04:05Z")
		for _, row := range out {
			row.At = at
			b, _ := json.Marshal(row)
			w.Write(append(b, '\n'))
		}
		return flushSync(w, f)
	}
	batch := deleteBatchSize
	if basis == basisV3Custody {
		batch = keV3BatchSize
	}
	err = retireRows(ctx, st, rows, live, pinned, pins, *limit, batch, record)
	if basis == basisV3Custody {
		_, uerr := keV3WriteUnresolved(ctx, *ledgerPath+".unresolved.tsv")
		err = errors.Join(err, uerr)
	}
	return err
}

// keV3GateRows keeps the --list rows the gate passes and returns the ones it dropped, for the re-hash list. A row
// that is not a gate manifest member at its size refuses the run: the list is wrong.
func keV3GateRows(g keV3Gate, rows []retireRow) ([]retireRow, []keV3Drop, error) {
	size, drop := map[string]int64{}, map[string]keV3Drop{}
	for _, m := range g.Members {
		size[m.Key] = m.Size
	}
	for _, d := range g.Rehash {
		size[d.Key], drop[d.Key] = d.Size, d
	}
	var kept []retireRow
	var dropped []keV3Drop
	for _, r := range rows {
		if n, ok := size[r.Key]; !ok || n != r.Size {
			return nil, nil, fmt.Errorf("--list key %q is not in the gate manifest at its size", r.Key)
		}
		if d, ok := drop[r.Key]; ok {
			dropped = append(dropped, d)
		} else {
			kept = append(kept, r)
		}
	}
	return kept, dropped, nil
}

// retireOutsideKeep is --basis outside-keep's whole-run refusal: a key in K, in
// --served, on the roster and not released, held by a DB set or owner prefix, or
// outside every --allowed-prefix refuses the run.
func retireOutsideKeep(read func(string, string) (sourceFile, error), rows []retireRow, keepPaths, refusePaths []string,
	servedPath, releasePath string, allowed []string, protect sourceFile, r *rules) error {
	refuse := map[string]string{}
	for _, p := range keepPaths {
		src, err := read("keep", p)
		if err != nil {
			return err
		}
		n := 0
		if err := src.eachLine(func(line string) error {
			n++
			var row struct {
				Key string `json:"key"`
			}
			if err := json.Unmarshal([]byte(line), &row); err != nil || row.Key == "" {
				return fmt.Errorf("%s: bad K row", p)
			}
			refuse[row.Key] = "k_roster"
			return nil
		}); err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("%s names no K rows: an empty K export refuses the run", p)
		}
	}
	served, err := readKeySet(read, "served", servedPath, true)
	if err != nil {
		return err
	}
	release, err := readKeySet(read, "roster_release", releasePath, false)
	if err != nil {
		return err
	}
	roster := map[string]bool{}
	for _, p := range refusePaths {
		src, err := read("refuse", p)
		if err != nil {
			return err
		}
		if n, err := parseRefuse(src, roster); err != nil {
			return err
		} else if n == 0 {
			return fmt.Errorf("%s names no refuse keys: an empty roster refuses the run", p)
		}
	}
	// Every DB key hold refuses on its own row, whatever order the export
	// lists it in: loadDBProtect keeps one reason per key (and lets a NAS
	// cleanup hold pass for delete's window classes), so a page_link row could
	// otherwise stand in for a stronger hold that the release would waive.
	if err := protect.eachCopyTSV(2, func(c []string) error {
		if retireKeyHolds[c[0]] {
			refuse[c[1]] = "db:" + c[0]
		}
		return nil
	}); err != nil {
		return err
	}
	for k := range release {
		if served[k] {
			return fmt.Errorf("--roster-release names %q, which the live or rollback generation serves", k)
		}
	}
	for _, row := range rows {
		if why := retireRefusal(row.Key, allowed, refuse, served, roster, release, r); why != "" {
			return fmt.Errorf("reviewed list key %q is protected (%s): the list is wrong, nothing is sent", row.Key, why)
		}
	}
	return nil
}

// keV3RetireRefusal names why a gate member may not leave under --basis v3-custody, or "": outside every
// --allowed-prefix, a K row no rule supersedes (a served row is superseded: a pinned key is skipped on its own, and
// the run holds the freeze), or an offline DB hold no live class releases.
func keV3RetireRefusal(m keV3Custody, allowed []string, kRows map[string][]keV3KRow, holds map[string][]string, r *rules, skip keV3Skip) string {
	if !slices.ContainsFunc(allowed, func(p string) bool { return strings.HasPrefix(m.Key, p) }) {
		return "outside_allowed_prefix"
	}
	if source := keV3KHeld(kRows[m.Key], m, true, skip.transferred[m.Key]); source != "" {
		return "k_roster:" + source
	}
	return keV3OfflineHold(m.Key, holds, r, skip)
}

// retireKeyHolds are the DB protect sets that hold a key outright. page_link is
// the one omitted: it restates the roster, and --roster-release lifts it (the
// v3-custody basis holds it too, unless not_live_served releases it).
var retireKeyHolds = map[string]bool{"stitch_input_hold": true, "nas_copy_pending": true, "nas_restore_pending": true,
	"nas_incident": true, "nas_cleanup_hold": true, "r2_survivor_key": true, "owner_keep_key": true}

// retireDBHolds is the v3-custody basis's key → its offline retireKeyHolds and page_link sets, read from the
// --db-protect COPY export. It is the same reader the wire's offline backstop compares against, so a key holding a
// COPY escape (a backslash, tab, newline…) is looked up by its real bytes, not the escaped ones.
func retireDBHolds(protect sourceFile) (map[string][]string, error) {
	holds := map[string][]string{}
	err := protect.eachCopyTSV(2, func(c []string) error {
		if retireKeyHolds[c[0]] || c[0] == "page_link" {
			holds[c[1]] = append(holds[c[1]], c[0])
		}
		return nil
	})
	return holds, err
}

// retireRefusal names why a key may not leave, or "" when no input holds it.
func retireRefusal(key string, allowed []string, refuse map[string]string, served, roster, release map[string]bool, r *rules) string {
	inPrefix := false
	for _, p := range allowed {
		inPrefix = inPrefix || strings.HasPrefix(key, p)
	}
	switch {
	case !inPrefix:
		return "outside_allowed_prefix"
	case refuse[key] != "":
		return refuse[key]
	case served[key]:
		return "served_live_or_rollback"
	case roster[key] && !release[key]:
		return "delivery_roster"
	}
	// The DB page_link row restates the roster: a key the run released (and
	// that no live or rollback page serves) loses that one hold, nothing else.
	if k, ok := r.Keys[key]; ok && !(release[key] && k.Reason == "db:page_link") {
		return k.Reason
	}
	for _, p := range r.Prefixes {
		if strings.HasPrefix(key, p.Prefix) {
			return p.Reason
		}
	}
	return ""
}

// retireRows sends the admitted rows in DeleteObjects batches. Before every
// batch each pinned input is re-hashed from disk; any change stops the run. A
// key the fresh listing does not show at its listed size, or one pinned names (the
// pinned generation serves it), is skipped (outside-keep only: v3-custody refuses
// such a list before this). A batch with a wire error or any failed member is
// recorded and ends the run: no further batch is sent and deleting is never retried.
func retireRows(ctx context.Context, st objectStore, rows []retireRow, live map[string]int64, pinned, pins map[string]string,
	limit, batchSize int, record func([]ledgerRow) error) error {
	var batch []retireRow
	sent := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		for name, sha := range pins {
			got, err := fileSHA256(name[strings.Index(name, ":")+1:])
			if err != nil || got != sha {
				return fmt.Errorf("%w: %s", errInputsChanged, name)
			}
		}
		keys := make([]string, len(batch))
		for i, row := range batch {
			keys[i] = row.Key
		}
		deleted, failed, err := st.DeleteObjects(ctx, keys)
		out := make([]ledgerRow, 0, len(batch))
		if err != nil {
			for _, row := range batch {
				out = append(out, ledgerRow{Key: row.Key, Size: row.Size, Outcome: outcomeFailed, Detail: err.Error()})
			}
			if rerr := record(out); rerr != nil {
				return rerr
			}
			return err
		}
		done := map[string]bool{}
		for _, k := range deleted {
			done[k] = true
		}
		for _, row := range batch {
			switch {
			case failed[row.Key] != "":
				out = append(out, ledgerRow{Key: row.Key, Size: row.Size, Outcome: outcomeFailed, Detail: failed[row.Key]})
			case done[row.Key]:
				out = append(out, ledgerRow{Key: row.Key, Size: row.Size, Outcome: outcomeDeleted})
			default:
				out = append(out, ledgerRow{Key: row.Key, Size: row.Size, Outcome: outcomeFailed, Detail: "absent_from_wire_result"})
			}
		}
		batch = batch[:0]
		if err := record(out); err != nil {
			return err
		}
		failures := 0
		for _, row := range out {
			if row.Outcome == outcomeFailed {
				failures++
			}
		}
		if failures > 0 {
			return fmt.Errorf("%d keys were not deleted: see the ledger; no further batch is sent", failures)
		}
		return nil
	}
	for _, row := range rows {
		if limit > 0 && sent >= limit {
			break
		}
		if why := pinned[row.Key]; why != "" {
			if err := record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected, Detail: why}}); err != nil {
				return err
			}
			continue
		}
		if size, ok := live[row.Key]; !ok || size != row.Size {
			if err := record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedChanged,
				Detail: "not_in_fresh_listing_at_listed_size"}}); err != nil {
				return err
			}
			continue
		}
		batch = append(batch, row)
		sent++
		if len(batch) == batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

// parseRetireList reads key<TAB>size rows: positive sizes, no duplicates, no
// padded keys.
func parseRetireList(src sourceFile) ([]retireRow, error) {
	var rows []retireRow
	seen := map[string]bool{}
	err := src.eachTSV(2, func(c []string) error {
		n, err := strconv.ParseInt(c[1], 10, 64)
		if err != nil || n <= 0 {
			return fmt.Errorf("list row %q: size must be positive", c[0])
		}
		if c[0] == "" || strings.TrimSpace(c[0]) != c[0] || seen[c[0]] {
			return fmt.Errorf("list row %q: empty, padded or duplicate key", c[0])
		}
		seen[c[0]] = true
		rows = append(rows, retireRow{c[0], n})
		return nil
	})
	if err == nil && len(rows) == 0 {
		err = errors.New("--list names no keys")
	}
	return rows, err
}

// readKeySet reads a one-key-per-line file; nonEmpty refuses an empty file.
func readKeySet(read func(string, string) (sourceFile, error), name, path string, nonEmpty bool) (map[string]bool, error) {
	src, err := read(name, path)
	if err != nil {
		return nil, err
	}
	set := map[string]bool{}
	n, err := parseRelease(src, set)
	if err == nil && nonEmpty && n == 0 {
		err = fmt.Errorf("%s is empty: refusing the run", path)
	}
	return set, err
}
