package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// keV3KSource is a K row's source (keepObject.Source), each with its own phase-2b rule (phase2b-design-v3.7 §K).
type keV3KSource int

const (
	keV3KOther      keV3KSource = iota // any source without a rule: the key stays (v4)
	keV3KServed                        // served, rollback, ke-serve: outside the pinned generation (not_live_served)
	keV3KRaw                           // ke_raw: only under v3_transfer
	keV3KReceiptKey                    // ke-sole-copy, ke-cover: the base V3 receipt of that exact key (Deniz's end state)
)

var keV3KSources = map[string]keV3KSource{
	keepSourceServed: keV3KServed, keepSourceRollback: keV3KServed, "ke-serve": keV3KServed,
	"ke_raw": keV3KRaw, keepSourceKECover: keV3KReceiptKey, "ke-sole-copy": keV3KReceiptKey,
}

// keV3KRow is one K row: its exact object and source.
type keV3KRow struct {
	Key, ETag, Source string
	Size              int64
}

// keV3KRows reads every K roster, every row of each key kept (a key may have rows of several sources). An empty
// roster, or a row without a key or a source, refuses: keV3KHeld reports a hold as its source, so a blank source
// would read as no hold.
func keV3KRows(read func(string, string) (sourceFile, error), paths []string) (map[string][]keV3KRow, error) {
	out := map[string][]keV3KRow{}
	for _, p := range paths {
		src, err := read("keep", p)
		if err != nil {
			return nil, err
		}
		n := 0
		if err := src.eachLine(func(line string) error {
			var row keV3KRow
			if err := json.Unmarshal([]byte(line), &row); err != nil || row.Key == "" || row.Source == "" {
				return fmt.Errorf("%s: bad K row", p)
			}
			out[row.Key] = append(out[row.Key], row)
			n++
			return nil
		}); err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, fmt.Errorf("%s names no K rows: an empty K export refuses the run", p)
		}
	}
	return out, nil
}

// keV3KHeld is the first K source of m's rows that no rule supersedes, or "" when every row is superseded:
// served/rollback/ke-serve when notLiveServed (the key is outside the pinned generation, which every caller refuses on
// its own, under the freeze), ke_raw when the key's reservation moves to V3 (transferred: its v3_transfer candidate or
// live waiver), ke-sole-copy and ke-cover by the V3 receipt of exactly that object (the K row's size and ETag are
// custody's). Any other source holds the key; its other reasons still apply.
func keV3KHeld(rows []keV3KRow, m keV3Custody, notLiveServed, transferred bool) string {
	for _, row := range rows {
		ok := false
		switch keV3KSources[row.Source] {
		case keV3KServed:
			ok = notLiveServed
		case keV3KRaw:
			ok = transferred
		case keV3KReceiptKey:
			ok = row.Size == m.Size && trimETag(row.ETag) == m.ETag
		}
		if !ok {
			return row.Source
		}
	}
	return ""
}

func newKEV3Skip() keV3Skip {
	return keV3Skip{pageLink: map[string]bool{}, ownerKeepPrefix: map[string]bool{}, transferred: map[string]bool{}}
}

// add records that key's class releases its hold (a row keV3SkipFilter kept).
func (s keV3Skip) add(key, class string) {
	switch class {
	case keV3NotLiveServed.String():
		s.pageLink[key] = true
	case keV3OwnerKeepPrefix.String():
		s.ownerKeepPrefix[key] = true
	case keV3Transfer.String():
		s.transferred[key] = true
	}
}

// keV3SkipsOf maps (key, class) rows whose class predicate holds to the wire's per-(set, key) skips.
func keV3SkipsOf(rows pgx.Rows) (keV3Skip, error) {
	skip := newKEV3Skip()
	for rows.Next() {
		var key, class string
		if err := rows.Scan(&key, &class); err != nil {
			return keV3Skip{}, wireRefusal("KE V3 class candidates unavailable", err)
		}
		skip.add(key, class)
	}
	if err := rows.Err(); err != nil {
		return keV3Skip{}, wireRefusal("KE V3 class candidates unavailable", err)
	}
	return skip, nil
}

// keV3OfflineHold is the first offline --db-protect hold the typed V3 basis keeps on key ("" when none): every
// retireKeyHolds set and page_link (sets: key → the export's sets naming it), and the owner prefixes, each passed over
// only where the key's live class predicate releases that same set (skip), as the wire's live query does.
func keV3OfflineHold(key string, sets map[string][]string, r *rules, skip keV3Skip) string {
	for _, set := range sets[key] {
		if !(set == "page_link" && skip.pageLink[key]) && !(set == "r2_survivor_key" && skip.transferred[key]) {
			return "db:" + set
		}
	}
	for _, p := range r.Prefixes {
		if strings.HasPrefix(key, p.Prefix) && !skip.ownerKeepPrefix[key] {
			return p.Reason
		}
	}
	return ""
}

// keV3RetirePage bounds one live-waiver read of retire's whole-run judge.
const keV3RetirePage = 1000

// keV3RetireJudge is retire's start-of-run judge: the frozen tuple this run read (keV3Frozen), then every gate key's
// live waivers, a page at a time: the per-(set, key) skips and the keys whose reservation moved to V3.
func keV3RetireJudge(ctx context.Context, reg keV3Registry, keys []string) (keV3Skip, error) {
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return keV3Skip{}, errors.New("KE V3 retire: database unavailable")
	}
	defer conn.Close(context.Background())
	skip := newKEV3Skip()
	return skip, pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		if err := keV3Frozen(ctx, tx, reg); err != nil {
			return err
		}
		for start := 0; start < len(keys); start += keV3RetirePage {
			if err := keV3ReadWaivers(ctx, tx, keys[start:min(start+keV3RetirePage, len(keys))], func(k, c string) {
				skip.add(k, c)
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

// keV3ReadWaivers reads each key's live waivers of the holds a typed class releases, and hands every (key, class) row
// to fn. Its own refusal keeps the driver's text out of the wire's.
func keV3ReadWaivers(ctx context.Context, tx pgx.Tx, keys []string, fn func(key, class string)) error {
	rows, err := tx.Query(ctx, `SELECT DISTINCT k, class::text FROM ke_v3_live_waivers($1) WHERE `+keV3SkipFilter, keys)
	if err != nil {
		return wireRefusal("KE V3 live waivers unavailable", err)
	}
	for rows.Next() {
		var key, class string
		if err := rows.Scan(&key, &class); err != nil {
			return wireRefusal("KE V3 live waivers unavailable", err)
		}
		fn(key, class)
	}
	if err := rows.Err(); err != nil {
		return wireRefusal("KE V3 live waivers unavailable", err)
	}
	return nil
}

// keV3WireLocks takes 0333's loader, NAS day-lane and per-key try-locks for keys; busy refuses.
func keV3WireLocks(ctx context.Context, tx pgx.Tx, keys []string) error {
	var ok bool
	if err := tx.QueryRow(ctx, "SELECT ke_v3_wire_locks($1)", keys).Scan(&ok); err != nil {
		return wireRefusal("KE V3 wire locks unavailable", err)
	}
	if !ok {
		return wireBlocked{msg: "KE V3 wire blocked: a loader, the NAS day lane or a key lock is busy"}
	}
	return nil
}

// keV3LiveSkips is the typed V3 wire's skip judge for recorded custody: under ke_v3_wire_locks and the frozen
// publication tuple (frozen), each key's live waivers (ke_v3_live_waivers), never a recorded flag, kept only where the
// waived reason is the hold itself (keV3SkipFilter, as record and the retire judge).
func keV3LiveSkips(keys []string, frozen func(context.Context, pgx.Tx) error) wireSkips {
	return func(ctx context.Context, tx pgx.Tx) (keV3Skip, error) {
		skip := newKEV3Skip()
		if err := keV3WireLocks(ctx, tx, keys); err != nil {
			return keV3Skip{}, err
		}
		if err := frozen(ctx, tx); err != nil {
			return keV3Skip{}, err
		}
		if err := keV3ReadWaivers(ctx, tx, keys, skip.add); err != nil {
			return keV3Skip{}, err
		}
		return skip, nil
	}
}

// keV3RetiredRefSQL names the first key with a KE V3 retire attempt, resolved or not.
const keV3RetiredRefSQL = `SELECT u.k FROM unnest($1::text[]) u(k) JOIN ke_v3_custody c ON c.object_key = u.k
 JOIN ke_v3_retire_attempts a ON a.custody_id = c.id ORDER BY u.k LIMIT 1`

// keV3RetiredRef is the K deleter's check at its survivor HEADs: the first survivor or cover key with a V3 retire
// attempt ("" when none). Its object may already be gone from R2, so nothing may rest on it.
func keV3RetiredRef(ctx context.Context, refs []string) (string, error) {
	if len(refs) == 0 {
		return "", nil
	}
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return "", errors.New("KE V3 retire attempt check: database unavailable")
	}
	defer conn.Close(context.Background())
	var key string
	if err := conn.QueryRow(ctx, keV3RetiredRefSQL, refs).Scan(&key); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	return key, nil
}

// keV3RefsNotRetired is the same check inside the guarded wire transaction (1187 held exclusively, so no V3 wire,
// which takes it too, can attempt a key meanwhile), with each ref's key lock taken shared, never waiting, through the
// DELETE.
func keV3RefsNotRetired(ctx context.Context, tx pgx.Tx, bucket string, refs []string) error {
	if len(refs) == 0 {
		return nil
	}
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT bool_and(pg_try_advisory_xact_lock_shared(nas_stitch_r2_hold_lock($1, k)))
 FROM unnest($2::text[]) k`, bucket, refs).Scan(&locked); err != nil {
		return wireRefusal("direct R2 delete survivor or cover key lock check unavailable", err)
	} else if !locked {
		return wireBlocked{msg: "direct R2 delete blocked: a survivor or cover key lock is busy"}
	}
	var key string
	err := tx.QueryRow(ctx, keV3RetiredRefSQL, refs).Scan(&key)
	if err == nil {
		return wireBlocked{msg: fmt.Sprintf("direct R2 delete blocked: survivor or cover %s has a KE V3 retire attempt", key)}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return wireRefusal("direct R2 delete KE V3 retire attempt check unavailable", err)
	}
	return nil
}

// keV3FreezeHeld locks the pin and freeze rows FOR SHARE NOWAIT for the rest of tx and requires the frozen tuple
// (ke_v3_freeze_lock), for a caller that reads no registry (reconcile, which never sends a DELETE).
func keV3FreezeHeld(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, "SELECT ke_v3_freeze_lock()"); err != nil {
		return wireRefusal("KE V3 refused: publication freeze unproven", err)
	}
	return nil
}
