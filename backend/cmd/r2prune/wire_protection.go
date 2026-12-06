package main

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// wireDeleteGuard is the single live admission at the remaining provider
// DELETE boundary. It holds the same transaction lock as the existing
// writer/retirement fences through the wire call. The reviewed offline
// protection export still classifies plans, but cannot guarantee that a
// survivor hasn't been added since export.
//
// refs are the K deleter's actual R2 survivor and cover keys for the batch: each must have no KE V3 retire attempt
// (checked under the same lock, with each ref's key lock, through the wire call).
type wireDeleteGuard func(ctx context.Context, bucket string, keys, refs []string, send func(context.Context) error) error

const wireDeleteTimeout = 30 * time.Second

// r2PruneLiveWireGuard binds the guard to the endpoint the store sends to and
// to the moment the store opened, before any identity HEAD: only an exact
// bucket+endpoint fence active since then admits its DELETEs.
func r2PruneLiveWireGuard(endpointSHA string, opened time.Time) wireDeleteGuard {
	return func(ctx context.Context, bucket string, keys, refs []string, send func(context.Context) error) error {
		return r2PruneLiveWireWith(ctx, bucket, endpointSHA, opened, keys, nil, func(ctx context.Context, tx pgx.Tx) error {
			return keV3RefsNotRetired(ctx, tx, bucket, refs)
		}, send)
	}
}

// r2PruneLiveWireWith is the guard with one more admission run in the same transaction, after every check above and
// under the same locks, right before the send: the K deleter's ref check, or retire --basis v3-custody's admission,
// whose skips (nil for every generic delete) name the per-(set, key) holds its typed classes waive under the lock.
func r2PruneLiveWireWith(ctx context.Context, bucket, endpointSHA string, opened time.Time, keys []string, skips wireSkips,
	extra func(context.Context, pgx.Tx) error, send func(context.Context) error) error {
	// Only the existing same-host PG* environment, never a DSN argument or
	// fallback DB. Missing configuration is a refusal, not a legacy route.
	if os.Getenv("PGHOST") == "" || os.Getenv("PGDATABASE") == "" || os.Getenv("PGUSER") == "" {
		return errors.New("direct R2 delete requires existing PG environment for live survivor admission")
	}
	ctx, cancel := context.WithTimeout(ctx, wireDeleteTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return wireRefusal("direct R2 delete survivor database unavailable", err)
	}
	defer conn.Close(context.Background())
	// Read-write only so the epoch row can be locked FOR SHARE; it writes
	// nothing and is always rolled back, never committed.
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return wireRefusal("direct R2 delete survivor transaction unavailable", err)
	}
	defer tx.Rollback(context.Background())
	if err := r2PruneCheckWireFence(ctx, tx, bucket, endpointSHA, opened, keys, skips); err != nil {
		return err
	}
	if err := extra(ctx, tx); err != nil {
		return err
	}
	// The exclusive writer-transition lock is held until this one no-retry
	// wire call returns: no writer is admitted and the fence cannot be lifted.
	return send(ctx)
}

// wireSkips judges, under the wire's locks, which batch keys a typed V3 class releases from which hold (nil: none).
type wireSkips func(context.Context, pgx.Tx) (keV3Skip, error)

// keV3Skip is the per-(set, key) skips of the typed V3 basis (phase2b-design-v3.7 §Wire basis), each a key whose live
// class predicate holds under the lock:
//   - pageLink (not_live_served): protect.sql's page_link set;
//   - ownerKeepPrefix (owner_keep_prefix): protect.sql's owner_keep_prefix set, and r2_owner_keep_held replaced by
//     its explicit three-part check (ke_v3_owner_keep_prefix_ok), never skipped;
//   - transferred (v3_transfer): protect.sql's r2_survivor_key set and the survivor guard (the wire already holds the
//     key's lock exclusively through ke_v3_wire_locks).
//
// nas_incident, nas_cleanup_hold, owner_keep_key and every other set are never skipped.
type keV3Skip struct {
	pageLink, ownerKeepPrefix, transferred map[string]bool
}

func r2PruneCheckWireFence(ctx context.Context, tx pgx.Tx, bucket, endpointSHA string, opened time.Time, keys []string, skips wireSkips) error {
	// The wire phase holds the protection epoch row shared, first, as 0201
	// requires: delivery holds and protection metadata lock it FOR UPDATE.
	var one int
	if err := tx.QueryRow(ctx, "SELECT 1 FROM r2_inverse_ke_epoch FOR SHARE NOWAIT").Scan(&one); err != nil {
		return wireRefusal("direct R2 delete blocked: R2 protection epoch busy or missing", err)
	}
	// Exclusive writer-transition lock: refuse while any writer admission or
	// fence transition is in flight, and hold off new ones through the wire.
	var locked bool
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(7343226011187)").Scan(&locked); err != nil || !locked {
		return wireRefusal("direct R2 delete blocked: R2 writer transition in flight", err)
	}
	// New holds (owner keep, recovery scope, delivery, retirement reservations)
	// take these exclusively and the wire holds them shared (0220, 0262), so
	// no hold can land between the live checks below and the DELETE.
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock_shared(7343226011103)
 AND pg_try_advisory_xact_lock_shared(7343226011101) AND pg_try_advisory_xact_lock_shared(7343226011220)`).Scan(&locked); err != nil || !locked {
		return wireRefusal("direct R2 delete blocked: R2 protection admission in flight", err)
	}
	// Under that lock the exact bucket+endpoint fence must be active and every
	// writer drained (0298). No fence, another endpoint or a live writer refuses.
	// The fence must also predate this run's identity checks, so no writer
	// was admitted between those HEADs and this DELETE.
	var blocked bool
	if err := tx.QueryRow(ctx, `SELECT r2_retirement_writes_blocked($1,$2) AND EXISTS(SELECT 1 FROM r2_retirement_writer_fences
 WHERE bucket=$1 AND endpoint_sha256=$2 AND activated_at<$3)`, bucket, endpointSHA, opened).Scan(&blocked); err != nil || !blocked {
		return wireRefusal("direct R2 delete blocked: exact R2 writer fence missing, newer than this run, or writers not drained", err)
	}
	// Confirm this database is the one with the exact, closed reviewed repair
	// scope already required by the existing export. Do not accept an empty
	// or uninitialised database as proof that no survivor reservations exist.
	var exact bool
	if err := tx.QueryRow(ctx, `SELECT NOT pg_is_in_recovery() AND $1='stoarama' AND repair_recovery_manifest_pin()=$2
 AND (SELECT count(*) FROM repair_recovery_scope WHERE bucket=$1)=$3
 AND EXISTS(SELECT 1 FROM repair_recovery_closed)
 AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id IS NOT NULL AND completed_at IS NULL)
 AND EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='storage_survivor_reservations' AND column_name='nas_ke_raw'
 AND table_schema=ANY(current_schemas(false)))`, bucket, repairManifestSHA, repairScopeCount).Scan(&exact); err != nil || !exact {
		return wireRefusal("direct R2 delete live reviewed protection scope unavailable", err)
	}
	var skip keV3Skip
	if skips != nil {
		var err error
		if skip, err = skips(ctx, tx); err != nil {
			return wireSkipRefusal(err)
		}
	}
	// This is the existing exact-key survivor write guard shared by all
	// supported R2 writers. No KE flag, policy pick or stale export can
	// override it. One refusal stops the whole wire batch. Only a key whose
	// live v3_transfer waiver moved its reservation's custody to V3 skips it.
	if _, err := tx.Exec(ctx, `SELECT storage_survivor_guard_r2_write($1,k) FROM unnest($2::text[]) k`, bucket,
		keysExcept(keys, skip.transferred)); err != nil {
		return wireRefusal("direct R2 delete blocked by live survivor protection", err)
	}
	var held string
	err := tx.QueryRow(ctx, `SELECT k FROM unnest($2::text[]) k WHERE r2_owner_keep_held($1,k) LIMIT 1`, bucket,
		keysExcept(keys, skip.ownerKeepPrefix)).Scan(&held)
	if err == nil {
		return wireBlocked{msg: fmt.Sprintf("direct R2 delete blocked by live owner keep: %s", held)}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return wireRefusal("direct R2 delete live owner keep check unavailable", err)
	}
	if len(skip.ownerKeepPrefix) > 0 {
		err := tx.QueryRow(ctx, `SELECT k FROM unnest($1::text[]) k WHERE NOT ke_v3_owner_keep_prefix_ok(k) LIMIT 1`,
			keysIn(keys, skip.ownerKeepPrefix)).Scan(&held)
		if err == nil {
			return wireBlocked{msg: fmt.Sprintf("direct R2 delete blocked by live owner keep (prefix, recovery, repair or writer): %s", held)}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return wireRefusal("direct R2 delete live owner keep check unavailable", err)
		}
	}
	sets, setKeys := liveHoldSkip(keys, skip)
	var set string
	err = tx.QueryRow(ctx, liveHoldQuery, keys, sets, setKeys).Scan(&set, &held)
	if err == nil {
		return wireBlocked{msg: fmt.Sprintf("direct R2 delete blocked by live %s hold: %s", set, held)}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return wireRefusal("direct R2 delete live hold check unavailable", err)
	}
	return nil
}

// wireBlocked is a deliberate refusal: our own text, naming the cause and never the driver's. The wire's skip and
// freeze path returns one, so an outer refusal can pass it through unchanged and only reduce anything else. cause is
// the context sentinel (deadline or cancel) a refusal ended on, never the driver's error, so an outer fence can still
// tell a context end after wrapping without Unwrap reaching the driver's text.
type wireBlocked struct {
	msg   string
	cause error
}

func (b wireBlocked) Error() string { return b.msg }

func (b wireBlocked) Unwrap() error { return b.cause }

// wireSkipRefusal passes a deliberate refusal through unchanged. Any other error comes from the driver and may carry a
// connection path into every ledger row of the batch, so it is reduced to its SQLSTATE.
func wireSkipRefusal(err error) error {
	var blocked wireBlocked
	if errors.As(err, &blocked) {
		return err
	}
	return wireRefusal("direct R2 delete live waiver check unavailable", err)
}

// wireRefusal names a refusal's cause by its SQLSTATE, or as a deadline or cancel, so an operator can tell a timed-out
// check (57014) from a held lock (55P03) or a real hold. It never carries the driver's text, which can hold a
// connection path into every ledger row of the batch. An S3 error keeps only its fixed parts, "HTTP 503 SlowDown": the
// status the service answered and the smithy API error code, never Error()/ErrorMessage(), whose text carries the
// request's endpoint.
func wireRefusal(msg string, err error) error {
	var pe *pgconn.PgError
	var api smithy.APIError
	var resp *smithyhttp.ResponseError
	var s3 []string
	if errors.As(err, &resp) && resp.Response != nil {
		s3 = append(s3, "HTTP "+strconv.Itoa(resp.HTTPStatusCode()))
	}
	if errors.As(err, &api) && api.ErrorCode() != "" {
		s3 = append(s3, api.ErrorCode())
	}
	switch {
	// A context end comes first: when the run's own clock ends a statement, the driver may still hand back the
	// server's cancel or a timeout, and the refusal must stay recognisable as that context end after any wrapping
	// so the dry fence still terminates its backend. cause carries only the sentinel, never the driver's error.
	case errors.Is(err, context.DeadlineExceeded):
		return wireBlocked{msg: msg + " (deadline exceeded)", cause: context.DeadlineExceeded}
	case errors.Is(err, context.Canceled):
		return wireBlocked{msg: msg + " (canceled)", cause: context.Canceled}
	case errors.As(err, &pe):
		return wireBlocked{msg: msg + " (SQLSTATE " + pe.Code + ")"}
	case len(s3) > 0:
		return wireBlocked{msg: msg + " (" + strings.Join(s3, " ") + ")"}
	}
	return wireBlocked{msg: msg}
}

//go:embed sql/protect.sql
var protectSQL string

// liveHoldSkip is the (set, key) pairs the live hold check passes over: for every key, the export rows that are not
// holds (an exemption, and the repair-scope sentinel the scope query above already checks exactly), and each typed V3
// skip.
func liveHoldSkip(keys []string, skip keV3Skip) (sets, setKeys []string) {
	add := func(set, k string) { sets, setKeys = append(sets, set), append(setKeys, k) }
	for _, k := range keys {
		add("page_exempt", k)
		add("owner_keep_scope", k)
		if skip.pageLink[k] {
			add("page_link", k)
		}
		if skip.ownerKeepPrefix[k] {
			add("owner_keep_prefix", k)
		}
		if skip.transferred[k] {
			add("r2_survivor_key", k)
		}
	}
	return sets, setKeys
}

// keysExcept and keysIn split keys by a skip set, in order.
func keysExcept(keys []string, skip map[string]bool) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if !skip[k] {
			out = append(out, k)
		}
	}
	return out
}

func keysIn(keys []string, skip map[string]bool) []string {
	out := make([]string, 0, len(skip))
	for _, k := range keys {
		if skip[k] {
			out = append(out, k)
		}
	}
	return out
}

// liveHoldSetName is the literal set name a protect.sql set selects first: its leading SELECT (a set may open with a
// WITH, whose own inner SELECTs are never at a line start).
var liveHoldSetName = regexp.MustCompile(`(?m)^\s*SELECT '([a-z0-9_]+)',`)

// liveHoldSetOf is a set body's name (liveHoldSetName's first match), or "" when it has none.
func liveHoldSetOf(body string) string {
	if name := liveHoldSetName.FindStringSubmatch(body); name != nil {
		return name[1]
	}
	return ""
}

// liveHoldArmName is the set name each UNION arm of a set selects (the same literal, wherever it appears).
var liveHoldArmName = regexp.MustCompile(`SELECT '([a-z0-9_]+)',`)

// liveHoldQuery re-runs every protect.sql export set live, under the lock,
// for the batch keys only, so the offline export and the wire share one source.
var liveHoldQuery = mustLiveHoldQuery(protectSQL)

// liveHoldTwinPrefix marks protect.sql's wire twins: SQL comment lines psql never runs, holding the key-driven form of
// an export set whose held-first form is fast for the whole export but not for a batch of keys.
const liveHoldTwinPrefix = "-- wire: "

func mustLiveHoldQuery(src string) string {
	sets := regexp.MustCompile(`(?s)COPY \((.*?)\) TO STDOUT;`).FindAllStringSubmatch(src, -1)
	if len(sets) == 0 || len(sets) != strings.Count(src, "COPY (") {
		panic("r2prune: protect.sql holds a statement the live hold check cannot run")
	}
	// One name per set, and how many sets select it: a twin replaces one COPY set, so a twin for a name two sets
	// carry (nas_incident has four, nas_restore_pending two) would silently replace all of them.
	names, seen := map[string]int{}, make([]string, len(sets))
	for i, m := range sets {
		if seen[i] = liveHoldSetOf(m[1]); seen[i] == "" {
			panic("r2prune: a protect.sql set has no leading set name the live hold check can filter by")
		}
		names[seen[i]]++
	}
	twins := liveHoldTwins(src)
	for name := range twins {
		switch n := names[name]; {
		case n == 0:
			panic("r2prune: a protect.sql -- wire: twin names " + name + ", but no COPY set selects it")
		case n > 1:
			panic(fmt.Sprintf("r2prune: a protect.sql -- wire: twin names the set %s, which %d COPY sets select: it could replace only one", name, n))
		}
	}
	parts := make([]string, len(sets))
	for i, m := range sets {
		name := seen[i]
		body := m[1]
		if twin, ok := twins[name]; ok {
			// The original set's WITH legitimately selects 'raw'/'collated' for its reserved files build; only its
			// depth-0 arms are the set's own.
			liveHoldArmsOf(body, name)
			body = twin
		}
		// This is the check the live hold query has always had at 2c9f4a14: every arm name anywhere in the body that
		// actually runs must be the set's.
		for _, arm := range liveHoldArmName.FindAllStringSubmatch(body, -1) {
			if arm[1] != name {
				panic("r2prune: a protect.sql set unions arms of two names; the live hold filter is per set")
			}
		}
		// Each set filters to the batch keys inside itself, so Postgres reaches them through the sets' key indexes
		// instead of building every hold first (at prod scale that took 79 s for 80 keys, past every wire timeout).
		// The outer match below needs x=k, or a prefix of x for owner_keep_prefix, so this drops only rows it could
		// never match.
		match := "k = ANY($1::text[])"
		if name == "owner_keep_prefix" {
			match = "EXISTS(SELECT 1 FROM unnest($1::text[]) x WHERE starts_with(x, k))"
		}
		parts[i] = "SELECT * FROM (" + body + ") q(s,k) WHERE " + match
	}
	return "SELECT s,k FROM (" + strings.Join(parts, "\nUNION ALL ") + `) h(s,k)
 WHERE EXISTS(SELECT 1 FROM unnest($1::text[]) x WHERE (x=k OR (s='owner_keep_prefix' AND starts_with(x,k)))
  AND NOT EXISTS(SELECT 1 FROM unnest($2::text[],$3::text[]) p(ps,pk) WHERE p.ps=h.s AND p.pk=x)) LIMIT 1`
}

// liveHoldArmsOf requires every arm of body to select name: the live hold filter is per set, so a set unioning two
// names would hold the wrong rows. Only the body's top-level SELECTs are arms; the ones inside a WITH (the
// held-first form's reserved-files build selects 'raw'/'collated' there) never reach the set's output.
func liveHoldArmsOf(body, name string) {
	const arm = "SELECT '"
	depth := 0
	for i := 0; i < len(body); i++ {
		switch body[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth != 0 || !strings.HasPrefix(body[i:], arm) {
			continue
		}
		rest := body[i+len(arm):]
		end := strings.IndexByte(rest, '\'')
		if end < 0 {
			continue
		}
		if rest[:end] != name {
			panic("r2prune: a protect.sql set unions arms of two names; the live hold filter is per set")
		}
	}
}

// liveHoldTwinLine is a comment line that means to be a twin: a "-- wire:" that is not the exact prefix (a missing
// space, extra spacing) silently drops an arm. The colon is required, so protect.sql's prose about "the wire's live
// check" stays a comment.
var liveHoldTwinLine = regexp.MustCompile(`^\s*--\s*wire\s*:`)

// liveHoldTwins is each set's key-driven form in protect.sql's "-- wire: " comment lines, by set name: one twin per
// set, each a run of consecutive lines with the prefix stripped and joined by newlines.
func liveHoldTwins(src string) map[string]string {
	twins := map[string]string{}
	var body []string
	flush := func() {
		if len(body) == 0 {
			return
		}
		text := strings.Join(body, "\n")
		body = body[:0]
		name := liveHoldSetName.FindStringSubmatch(text)
		if name == nil {
			panic("r2prune: a protect.sql -- wire: twin has no leading set name the live hold check can filter by")
		}
		for _, arm := range liveHoldArmName.FindAllStringSubmatch(text, -1) {
			if arm[1] != name[1] {
				panic("r2prune: a protect.sql -- wire: twin unions arms of two names (" + arm[1] + ", " + name[1] + ")")
			}
		}
		if _, ok := twins[name[1]]; ok {
			panic("r2prune: two protect.sql -- wire: twins name the set " + name[1])
		}
		twins[name[1]] = text
	}
	for _, line := range strings.Split(src, "\n") {
		if rest, ok := strings.CutPrefix(line, liveHoldTwinPrefix); ok {
			body = append(body, rest)
			continue
		}
		if liveHoldTwinLine.MatchString(line) {
			panic("r2prune: a protect.sql -- wire comment line does not start with the exact prefix " +
				strconv.Quote(liveHoldTwinPrefix) + ": " + line)
		}
		flush()
	}
	flush()
	return twins
}
