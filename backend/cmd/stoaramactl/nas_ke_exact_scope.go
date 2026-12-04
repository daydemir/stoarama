package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

const (
	nasKEExactScopeSHA       = "aa7bf48824a0926a5e338d61d36aa19d9cc7cae044c9638103e540582a4a9f91"
	nasKEExactScopeCohortSHA = "cdbfcc455ed181a3de63fd9ecd64fe416bbe0152d9b9681a090a3db4c7b809ba"
	nasKEExactScopeProofSHA  = "188217fd804d332290e5bee52742bd222f8977d7b6c8f813246cc8286d2121cd"
	nasKEExactScopeHeader    = "clip_id\trecording_id\tstream_id\tlocal_date\tsize_bytes\tsha256\trelative_path"
	nasKEExactScopeClips     = 54729
	nasKEExactScopeDays      = 78
	nasKEExactScopeKeys      = 6779
	nasKEExactScopeBytes     = 723314444332
)

const nasKEExactScopeUsage = `usage:
  stoaramactl nas-ke-source-scope load --roster FILE --expected-sha256 SHA
      --keep-keys KEYS.tsv.gz --expected-keep-sha256 SHA --dry-run
  stoaramactl nas-ke-source-scope load --roster FILE --expected-sha256 SHA
      --keep-keys KEYS.tsv.gz --expected-keep-sha256 SHA --apply
      --expected-dry-run-sha256 SHA

Exact approved 78-day KE source-hold roster only. Dry-run inserts and checks
the scope inside a transaction that rolls back. Apply repeats the proofs and
requires the reviewed dry-run digest before committing. Neither command creates,
enables or permits a cleanup plan. The normal day lane retains every other gate.`

type nasKEExactScopeRow struct {
	clip, recording, stream, size int64
	date                          time.Time
	sha, relative                 string
}

func parseNASKEExactScope(raw []byte, expected string) ([]nasKEExactScopeRow, error) {
	digest, err := nasRosterSHA(expected, nasKESurvivorSHA(raw), "KE source scope")
	if err != nil {
		return nil, err
	}
	if digest != nasKEExactScopeSHA {
		return nil, errors.New("KE source scope is not the approved roster")
	}
	lines := strings.Split(string(raw), "\n")
	if len(lines) != nasKEExactScopeClips+2 || lines[0] != nasKEExactScopeHeader || lines[len(lines)-1] != "" {
		return nil, errors.New("KE source scope has invalid header or row count")
	}
	rows := make([]nasKEExactScopeRow, 0, nasKEExactScopeClips)
	var bytes int64
	days := make(map[string]bool)
	for i, line := range lines[1 : len(lines)-1] {
		f := strings.Split(line, "\t")
		if len(f) != 7 {
			return nil, fmt.Errorf("invalid KE source scope row %d", i+1)
		}
		var n [4]int64
		for j, field := range []int{0, 1, 2, 4} {
			n[j], err = strconv.ParseInt(f[field], 10, 64)
			if err != nil || n[j] <= 0 || strconv.FormatInt(n[j], 10) != f[field] {
				return nil, fmt.Errorf("invalid KE source scope row %d", i+1)
			}
		}
		date, err := time.Parse(time.DateOnly, f[3])
		if err != nil || !nasKELowerHex(f[5], 32) || f[6] == "" || path.IsAbs(f[6]) ||
			path.Clean(f[6]) != f[6] || f[6] == ".." || strings.HasPrefix(f[6], "../") || strings.ContainsAny(f[6], "\r\x00") ||
			(i > 0 && n[0] <= rows[i-1].clip) {
			return nil, fmt.Errorf("invalid KE source scope row %d", i+1)
		}
		rows = append(rows, nasKEExactScopeRow{clip: n[0], recording: n[1], stream: n[2], size: n[3],
			date: date, sha: f[5], relative: f[6]})
		bytes += n[3]
		days[f[2]+"\t"+f[3]+"\t"+path.Dir(f[6])] = true
	}
	if len(days) != nasKEExactScopeDays || bytes != nasKEExactScopeBytes {
		return nil, errors.New("KE source scope day or byte totals differ")
	}
	return rows, nil
}

// The K snapshot is independently pinned by the operator, and every exact
// covering key must carry both reasons: registered KE lineage and the survivor
// roster. No prefix or unstated reason can substitute for an exact key.
func nasKEExactScopeKeep(raw []byte, rows []nasKESurvivorRow) error {
	z, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return errors.New("K keepfile unreadable")
	}
	defer z.Close()
	need := make(map[string]bool, len(rows))
	for _, row := range rows {
		need[row.Key] = false
	}
	scanner := bufio.NewScanner(z)
	scanner.Buffer(make([]byte, 4096), 64<<10)
	for scanner.Scan() {
		key, reasons, ok := strings.Cut(scanner.Text(), "\t")
		done, wanted := need[key]
		if !wanted {
			continue
		}
		if !ok || done {
			return fmt.Errorf("K keepfile repeats or malforms key %s", key)
		}
		ke, roster := false, false
		for _, reason := range strings.Split(reasons, ",") {
			ke = ke || reason == "ke_stitched"
			roster = roster || reason == "k_roster"
		}
		if !ke || !roster {
			return fmt.Errorf("K keepfile does not protect %s by both KE lineage and roster", key)
		}
		need[key] = true
	}
	if err := scanner.Err(); err != nil {
		return errors.New("K keepfile unreadable")
	}
	for key, found := range need {
		if !found {
			return fmt.Errorf("K keepfile omits scope cover %s", key)
		}
	}
	return nil
}

func importNASKEExactScope(ctx context.Context, tx pgx.Tx, rows []nasKEExactScopeRow, keep []byte, store *r2.Client) (api.NASKEExactScopeReport, error) {
	var report api.NASKEExactScopeReport
	// Same locks as the existing day lane and roster loaders. Import is only
	// performed at a quiet runner boundary. No active or expired unresolved
	// permits may overlap this transaction.
	for _, lock := range []string{
		`SELECT nas_cleanup_gss_roster_lock(false)`,
		`SELECT nas_cleanup_best14_lock(false)`,
		`SELECT pg_advisory_xact_lock(7343226011282)`,
		`SELECT pg_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13)`,
	} {
		if _, err := tx.Exec(ctx, lock); err != nil {
			return report, errors.New("KE source scope authority locks unavailable")
		}
	}
	var quiet bool
	if err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM nas_cleanup_day_plans WHERE mode='enabled')
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_plans WHERE mode='enabled')
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_batches WHERE mode='enabled')
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_units WHERE state='permitted'
  OR (attempt>0 AND state NOT IN ('deleted','accounted','retired')))
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope)`).Scan(&quiet); err != nil || !quiet {
		return report, errors.New("KE source scope needs an empty roster and quiet reconciled day lane")
	}
	// COPY into a temporary table and insert exactly one statement into the
	// guarded scope. Its trigger validates the canonical digest and all rows.
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE nas_ke_exact_scope_import
 (clip_id bigint, recording_id bigint, stream_id bigint, local_date date, size_bytes bigint, sha256 text, relative_path text) ON COMMIT DROP`); err != nil {
		return report, errors.New("KE source scope import unavailable")
	}
	n, err := tx.CopyFrom(ctx, pgx.Identifier{"nas_ke_exact_scope_import"},
		[]string{"clip_id", "recording_id", "stream_id", "local_date", "size_bytes", "sha256", "relative_path"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			return []any{r.clip, r.recording, r.stream, r.date, r.size, r.sha, r.relative}, nil
		}))
	if err != nil || n != int64(len(rows)) {
		return report, errors.New("KE source scope roster copy failed")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_ke_source_scope
 (clip_id,recording_id,stream_id,local_date,size_bytes,sha256,relative_path,survivor_load_id)
 SELECT i.*,(SELECT max(id) FROM nas_cleanup_ke_survivor_loads) FROM nas_ke_exact_scope_import i`); err != nil {
		return report, fmt.Errorf("KE source scope refused: %w", err)
	}
	// The trigger checked every scope row against this exact latest load,
	// which our lock pins. Require K and live HEAD for its entire cover set,
	// including any day another normal predicate will keep. The real day
	// check below re-reads the scope-aware cover function itself.
	covers, err := tx.Query(ctx, `SELECT DISTINCT k.object_key,k.size_bytes,k.sha256,k.etag
 FROM nas_cleanup_ke_source_scope s JOIN nas_cleanup_ke_survivors k ON k.clip_id=s.clip_id
 WHERE k.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads) ORDER BY 1`)
	if err != nil {
		return report, errors.New("KE source scope cover query failed")
	}
	var outputs []nasKESurvivorRow
	for covers.Next() {
		var row nasKESurvivorRow
		if err := covers.Scan(&row.Key, &row.Size, &row.SHA256, &row.ETag); err != nil {
			covers.Close()
			return report, errors.New("KE source scope cover query failed")
		}
		if len(outputs) > 0 && outputs[len(outputs)-1].Key == row.Key {
			covers.Close()
			return report, errors.New("KE source scope cover identity conflict")
		}
		outputs = append(outputs, row)
	}
	covers.Close()
	if err := covers.Err(); err != nil || len(outputs) != nasKEExactScopeKeys {
		return report, errors.New("KE source scope cover count differs from reviewed 6779 keys")
	}
	if err := nasKEExactScopeKeep(keep, outputs); err != nil {
		return report, err
	}
	if err := nasKESurvivorHeads(ctx, store, outputs); err != nil {
		return report, err
	}
	return api.NASKEExactScopeDryRun(ctx, tx, store)
}

func nasKEExactScopeReportSHA(report api.NASKEExactScopeReport, keep []byte) (string, error) {
	encoded, err := json.Marshal(struct {
		RosterSHA string                    `json:"roster_sha256"`
		KeepSHA   string                    `json:"keep_sha256"`
		Report    api.NASKEExactScopeReport `json:"report"`
	}{nasKEExactScopeSHA, nasKESurvivorSHA(keep), report})
	if err != nil {
		return "", errors.New("KE source scope report failed")
	}
	return nasKESurvivorSHA(encoded), nil
}

func runNASKEExactScope(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 || args[0] != "load" {
		log.Fatal(nasKEExactScopeUsage)
	}
	fs := flag.NewFlagSet("nas-ke-source-scope load", flag.ExitOnError)
	rosterPath := fs.String("roster", "", "exact reviewed catalogue TSV")
	rosterSHA := fs.String("expected-sha256", "", "approved roster digest")
	keepPath := fs.String("keep-keys", "", "pinned post-load K keys.tsv.gz")
	keepSHA := fs.String("expected-keep-sha256", "", "reviewed K keepfile digest")
	dry := fs.Bool("dry-run", false, "rollback after proof")
	apply := fs.Bool("apply", false, "commit the reviewed scope")
	expectedReport := fs.String("expected-dry-run-sha256", "", "reviewed dry-run report digest, required for apply")
	if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *dry == *apply || *rosterPath == "" || *keepPath == "" ||
		(*apply && !nasKELowerHex(*expectedReport, 32)) || (*dry && *expectedReport != "") {
		log.Fatal(nasKEExactScopeUsage)
	}
	raw, err := os.ReadFile(*rosterPath)
	if err != nil {
		log.Fatal("KE source scope roster unreadable")
	}
	rows, err := parseNASKEExactScope(raw, *rosterSHA)
	if err != nil {
		log.Fatal(err)
	}
	keep, err := os.ReadFile(*keepPath)
	if err != nil {
		log.Fatal("K keepfile unreadable")
	}
	if _, err := nasRosterSHA(*keepSHA, nasKESurvivorSHA(keep), "K keepfile"); err != nil {
		log.Fatal(err)
	}
	report, err := runNASKEExactScopeImport(ctx, cfg, rows, keep, *expectedReport, *apply)
	if err != nil {
		log.Fatal(err)
	}
	reportSHA, err := nasKEExactScopeReportSHA(report, keep)
	if err != nil {
		log.Fatal("KE source scope report failed")
	}
	phase := "KE_SOURCE_SCOPE_DRY_RUN_ROLLED_BACK"
	if *apply {
		phase = "KE_SOURCE_SCOPE_LOADED"
	}
	_ = json.NewEncoder(os.Stdout).Encode(map[string]any{
		"phase": phase, "roster_sha256": *rosterSHA, "keep_sha256": *keepSHA,
		"cohort_sha256": nasKEExactScopeCohortSHA, "live_proof_sha256": nasKEExactScopeProofSHA,
		"dry_run_sha256": reportSHA, "report": report,
	})
}

func runNASKEExactScopeImport(ctx context.Context, cfg config.Config, rows []nasKEExactScopeRow, keep []byte, expected string, apply bool) (api.NASKEExactScopeReport, error) {
	var empty api.NASKEExactScopeReport
	if err := cfg.ValidateR2(); err != nil || cfg.R2Bucket != "stoarama" {
		return empty, errors.New("dataset storage unavailable")
	}
	store, err := r2.New(ctx, r2.Config{AccountID: cfg.R2AccountID, AccessKey: cfg.R2AccessKeyID, SecretKey: cfg.R2SecretAccessKey,
		Region: cfg.R2Region, Bucket: cfg.R2Bucket, Endpoint: cfg.R2Endpoint})
	if err != nil {
		return empty, errors.New("dataset storage unavailable")
	}
	pool, err := r2RetireOpenPool(ctx, cfg, false)
	if err != nil {
		return empty, errors.New("database unavailable")
	}
	defer pool.Close()
	ctx, cancel := context.WithTimeout(ctx, 12*time.Minute)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return empty, errors.New("database unavailable")
	}
	defer tx.Rollback(ctx)
	report, err := importNASKEExactScope(ctx, tx, rows, keep, store)
	if err != nil {
		return empty, err
	}
	if len(report.Days) != nasKEExactScopeDays {
		return empty, errors.New("KE source scope dry-run day count differs")
	}
	if !apply {
		if err := tx.Rollback(ctx); err != nil {
			return empty, errors.New("KE source scope dry-run rollback failed")
		}
		return report, nil
	}
	if report.EligibleDays == 0 {
		return empty, errors.New("KE source scope has no eligible days")
	}
	reportSHA, err := nasKEExactScopeReportSHA(report, keep)
	if err != nil {
		return empty, errors.New("KE source scope report failed")
	}
	if _, err := nasRosterSHA(expected, reportSHA, "KE source scope dry-run"); err != nil {
		return empty, err
	}
	if err := tx.Commit(ctx); err != nil {
		return empty, errors.New("KE source scope commit failed")
	}
	return report, nil
}
