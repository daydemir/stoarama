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
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

// delivery_nas_source_holds (0189) is immutable and every NAS cleanup candidate
// reads it, so a stale hold on an old delivery generation pins footage the owner
// already decided not to keep. 0285 adds the one reviewed way to stop such a row
// holding: an append-only release, by clip id, from a pinned list.
//
// Owner (Deniz, Nov 28/29): "Live + 1 rollback"; keep-20 on the NAS, stitched on
// R2, Best-14 on R2. Chief of staff (Mooney, Nov 30) approved releasing exactly
// the delivery source holds of the Aug/Sep goodplus and nightly-v2 generations,
// which are neither live nor rollback. KE and keep-20 stay protected regardless.
//
// Every eligibility rule lives in SQL (delivery_nas_source_hold_release_checks),
// so the list this command builds is exactly the set the release accepts: the
// plan step names only rows the checks left unrefused, and the release re-checks
// every row at insert time under the roster fence.

const nasDayHoldReleaseUsage = `usage:
  stoaramactl nas-day-hold-release plan --out FILE [--json]
      Read-only. Lists, by clip id, every delivery source hold (0189) that is
      eligible for release under 0285: a completed GSS roster load in force, its
      index recorded, the public pin serving that load's live generation, the
      clip attributed only to generations that are neither live nor rollback, a
      non-Keep-Everything stream with a pinned keep-20 window, and no day of the
      clip inside keep-20 (with its guard band), inside Best-14, or intersecting
      the keep-20 window. Writes one JSON list, atomically, whose digest the
      release step pins. Reports every refusal and how many clips it excludes.
  stoaramactl nas-day-hold-release release --file FILE --expected-sha256 SHA
      --decision TEXT [--json]
      Append-only and idempotent. Records the reviewed list digest and one
      release row per clip in one transaction; any row the checks now refuse
      aborts it, so nothing is released. Re-running the same list releases
      nothing new and succeeds. Releases only the NAS day lane's hold: the
      delivery page and the R2 lanes keep refusing the same row.
  stoaramactl nas-day-hold-release status [--json]`

// nasDayHoldReleaseRow is one clip id in the release list.
type nasDayHoldReleaseRow struct {
	ClipID int64 `json:"clip_id"`
}

// nasDayHoldReleaseList is the pinned file: the roster load the list was built
// against and the ascending clip ids it names. Refusals is informational only
// and is not part of the digest.
type nasDayHoldReleaseList struct {
	SchemaVersion      int                    `json:"schema_version"`
	GSSLoadID          int64                  `json:"gss_load_id"`
	LiveGeneration     string                 `json:"live_generation"`
	RollbackGeneration string                 `json:"rollback_generation"`
	Clips              []nasDayHoldReleaseRow `json:"clips"`
	Refusals           map[string]int64       `json:"refusals,omitempty"`
}

// nasDayHoldReleaseDigest binds the load, the generation pair and the ordered
// clip ids. Two files naming the same clips against the same load are one
// reviewed list, whatever their formatting.
func nasDayHoldReleaseDigest(list nasDayHoldReleaseList) string {
	var b strings.Builder
	fmt.Fprintf(&b, "gss_load %d\nlive %s\nrollback %s\n", list.GSSLoadID, list.LiveGeneration, list.RollbackGeneration)
	for _, row := range list.Clips {
		fmt.Fprintf(&b, "clip %d\n", row.ClipID)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

// nasDayHoldReleaseCurrentLoad is the roster load in force, or an error when
// none is complete: without one nothing is provably older.
func nasDayHoldReleaseCurrentLoad(ctx context.Context, pool *pgxpool.Pool) (id int64, live, rollback string, err error) {
	err = pool.QueryRow(ctx, `SELECT l.id, l.live_generation,
 coalesce(nullif(l.rollback_generation, ''), coalesce((
  SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
  WHERE p.id < l.id AND p.live_generation <> l.live_generation ORDER BY p.id DESC LIMIT 1), ''))
 FROM nas_cleanup_gss_roster_loads l ORDER BY l.id DESC LIMIT 1`).Scan(&id, &live, &rollback)
	if err != nil {
		return 0, "", "", errors.New("no completed GSS roster load: nothing is provably older")
	}
	return id, live, rollback, nil
}

// nasDayHoldReleasePlan reads the eligible set: one read-only statement over the
// checks view plus the load the list is pinned to. It never writes.
func nasDayHoldReleasePlan(ctx context.Context, pool *pgxpool.Pool) (nasDayHoldReleaseList, error) {
	list := nasDayHoldReleaseList{SchemaVersion: 1, Refusals: map[string]int64{}}
	load, live, rollback, err := nasDayHoldReleaseCurrentLoad(ctx, pool)
	if err != nil {
		return list, err
	}
	list.GSSLoadID, list.LiveGeneration, list.RollbackGeneration = load, live, rollback
	rows, err := pool.Query(ctx, `SELECT clip_id, refusal FROM delivery_nas_source_hold_release_checks c
 WHERE NOT delivery_nas_source_hold_released(c.clip_id) ORDER BY clip_id`)
	if err != nil {
		return list, errors.New("delivery source hold release checks unavailable")
	}
	defer rows.Close()
	for rows.Next() {
		var clip int64
		var refusal *string
		if err := rows.Scan(&clip, &refusal); err != nil {
			return list, err
		}
		if refusal != nil {
			list.Refusals[*refusal]++
			continue
		}
		list.Clips = append(list.Clips, nasDayHoldReleaseRow{ClipID: clip})
	}
	if err := rows.Err(); err != nil {
		return list, err
	}
	if len(list.Clips) == 0 {
		return list, errors.New("no delivery source hold is eligible for release")
	}
	return list, nil
}

// writeNASDayHoldReleaseList writes the list once, atomically, at 0600. The
// destination must not exist, so an approved file is never silently replaced.
func writeNASDayHoldReleaseList(path string, list nasDayHoldReleaseList) error {
	raw, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".nas-day-hold-release-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err := file.Chmod(0o600); err != nil {
		file.Close()
		return err
	}
	if _, err := file.Write(append(raw, '\n')); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Link(file.Name(), path)
}

// readNASDayHoldReleaseList parses a pinned list: one schema, one load, ascending
// distinct clip ids. Every malformation refuses, so a hand-edited or truncated
// file can never reach the release.
func readNASDayHoldReleaseList(path string) (nasDayHoldReleaseList, error) {
	var list nasDayHoldReleaseList
	raw, err := os.ReadFile(path)
	if err != nil {
		return list, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&list); err != nil || decoder.More() {
		return list, errors.New("the release list is not one JSON object")
	}
	if list.SchemaVersion != 1 || list.GSSLoadID <= 0 || list.LiveGeneration == "" {
		return list, errors.New("the release list has no schema, load or live generation")
	}
	if len(list.Clips) == 0 {
		return list, errors.New("the release list names no clips")
	}
	for i, row := range list.Clips {
		if row.ClipID <= 0 || (i > 0 && row.ClipID <= list.Clips[i-1].ClipID) {
			return list, fmt.Errorf("release list row %d is not an ascending distinct clip id", i+1)
		}
	}
	return list, nil
}

// nasDayHoldReleaseApply records the roster and the release rows in one
// transaction. The digest must be the file's own, the roster row carries the
// load and generation pair the plan pinned, and one INSERT releases every clip:
// any row the checks now refuse raises and the transaction rolls back whole.
func nasDayHoldReleaseApply(ctx context.Context, pool *pgxpool.Pool, list nasDayHoldReleaseList, digest, decision string) (map[string]any, error) {
	ids := make([]int64, len(list.Clips))
	for i, row := range list.Clips {
		ids[i] = row.ClipID
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, errors.New("database unavailable")
	}
	defer tx.Rollback(ctx)
	var already int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM delivery_nas_source_hold_releases r
 WHERE r.clip_id = ANY($1::bigint[]) AND r.roster_sha256 = $2`, ids, digest).Scan(&already); err != nil {
		return nil, errors.New("release state unavailable")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO delivery_nas_source_hold_release_rosters(roster_sha256,gss_load_id,live_generation,rollback_generation,clips,decision)
 VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT (roster_sha256) DO NOTHING`,
		digest, list.GSSLoadID, list.LiveGeneration, list.RollbackGeneration, int64(len(ids)), decision); err != nil {
		return nil, fmt.Errorf("release roster refused: %w", err)
	}
	tag, err := tx.Exec(ctx, `INSERT INTO delivery_nas_source_hold_releases(clip_id,roster_sha256)
 SELECT id,$2 FROM unnest($1::bigint[]) id ON CONFLICT (clip_id) DO NOTHING`, ids, digest)
	if err != nil {
		return nil, fmt.Errorf("release refused: %w", err)
	}
	if tag.RowsAffected()+already != int64(len(ids)) {
		return nil, errors.New("a clip this list names already belongs to another release roster")
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, errors.New("release commit failed")
	}
	return map[string]any{"phase": "DELIVERY_SOURCE_HOLDS_RELEASED", "roster_sha256": digest,
		"gss_load_id": list.GSSLoadID, "live_generation": list.LiveGeneration,
		"rollback_generation": list.RollbackGeneration, "clips": len(ids),
		"released": tag.RowsAffected(), "already_released": already}, nil
}

// nasDayHoldReleaseRefusalTotal and nasDayHoldReleaseRefusalText report the
// plan's refusals in a stable order, so two runs over one database read alike.
func nasDayHoldReleaseRefusalTotal(refusals map[string]int64) int64 {
	var n int64
	for _, v := range refusals {
		n += v
	}
	return n
}

func nasDayHoldReleaseRefusalText(refusals map[string]int64) string {
	reasons := make([]string, 0, len(refusals))
	for reason := range refusals {
		reasons = append(reasons, fmt.Sprintf("%s (%d)", reason, refusals[reason]))
	}
	sort.Strings(reasons)
	return strings.Join(reasons, "; ")
}

func runNASDayHoldRelease(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(nasDayHoldReleaseUsage)
	}
	switch args[0] {
	case "plan":
		fs := flag.NewFlagSet("nas-day-hold-release plan", flag.ExitOnError)
		out := fs.String("out", "", "new path for the pinned release list")
		asJSON := fs.Bool("json", false, "emit a JSON summary")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *out == "" {
			log.Fatal(nasDayHoldReleaseUsage)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, true)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		list, err := nasDayHoldReleasePlan(ctx, pool)
		if err != nil {
			log.Fatal(err)
		}
		if err := writeNASDayHoldReleaseList(*out, list); err != nil {
			log.Fatal(err)
		}
		digest := nasDayHoldReleaseDigest(list)
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"path": *out, "sha256": digest,
				"clips": len(list.Clips), "gss_load_id": list.GSSLoadID, "live_generation": list.LiveGeneration,
				"rollback_generation": list.RollbackGeneration, "refused": nasDayHoldReleaseRefusalTotal(list.Refusals),
				"refusals": list.Refusals})
			return
		}
		fmt.Printf("delivery source hold release: %d clips eligible, %d refused (%s)\nsha256 %s\n",
			len(list.Clips), nasDayHoldReleaseRefusalTotal(list.Refusals), nasDayHoldReleaseRefusalText(list.Refusals), digest)
	case "release":
		fs := flag.NewFlagSet("nas-day-hold-release release", flag.ExitOnError)
		file := fs.String("file", "", "pinned release list")
		sha := fs.String("expected-sha256", "", "reviewed list digest")
		decision := fs.String("decision", "", "the owner decision this release names")
		asJSON := fs.Bool("json", false, "emit a JSON summary")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *file == "" || *sha == "" || *decision == "" {
			log.Fatal(nasDayHoldReleaseUsage)
		}
		list, err := readNASDayHoldReleaseList(*file)
		if err != nil {
			log.Fatal(err)
		}
		if got := nasDayHoldReleaseDigest(list); got != strings.ToLower(*sha) {
			log.Fatal("the release list differs from its approved digest")
		}
		pool, err := r2RetireOpenPool(ctx, cfg, false)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		summary, err := nasDayHoldReleaseApply(ctx, pool, list, strings.ToLower(*sha), *decision)
		if err != nil {
			log.Fatal(err)
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(summary)
			return
		}
		fmt.Printf("delivery source hold release: %d clips, %d released, %d already released\n",
			summary["clips"], summary["released"], summary["already_released"])
	case "status":
		fs := flag.NewFlagSet("nas-day-hold-release status", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "emit JSON")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 {
			log.Fatal(nasDayHoldReleaseUsage)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, true)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		var holds, released, eligible int64
		if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM delivery_nas_source_holds),
  (SELECT count(*) FROM delivery_nas_source_hold_releases),
  (SELECT count(*) FROM delivery_nas_source_hold_release_checks c
   WHERE c.refusal IS NULL AND NOT delivery_nas_source_hold_released(c.clip_id))`).Scan(&holds, &released, &eligible); err != nil {
			log.Fatal("delivery source hold release state unavailable")
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"holds": holds, "released": released, "eligible": eligible})
			return
		}
		fmt.Printf("delivery source holds: %d (%d released, %d eligible now)\n", holds, released, eligible)
	default:
		log.Fatal(nasDayHoldReleaseUsage)
	}
}
