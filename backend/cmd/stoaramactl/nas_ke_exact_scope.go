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
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
      --dry-run-proof FILE --expected-dry-run-sha256 SHA

Exact approved 78-day KE source-hold roster only. Dry-run uses a repeatable-read
snapshot, checks all covers and days, and rolls back the uncommitted scope.
Apply requires the exact reviewed JSON proof file and a quiet day lane; it
revalidates the guarded scope and compares its pinned authority and covers.
Eligibility and pilot balance in the dry-run are observations, not permits.
Neither command creates, enables or permits a cleanup plan.`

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

// Only apply takes authority locks. The preview must never hold those locks
// across R2 HEADs; its uncommitted scope is invisible to the live day lane.
func lockNASKEExactScope(ctx context.Context, tx pgx.Tx) error {
	for _, lock := range []string{
		`SELECT pg_advisory_xact_lock_shared(7343226011187)`,
		`SELECT nas_cleanup_gss_roster_lock(false)`,
		`SELECT nas_cleanup_best14_lock(false)`,
		`SELECT pg_advisory_xact_lock(7343226011282)`,
		`SELECT pg_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13)`,
	} {
		if _, err := tx.Exec(ctx, lock); err != nil {
			return errors.New("KE source scope authority locks unavailable")
		}
	}
	return nil
}

func nasKEExactScopeQuiet(ctx context.Context, tx pgx.Tx) (bool, error) {
	var quiet bool
	err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM nas_cleanup_day_plans WHERE mode='enabled')
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_plans WHERE mode='enabled')
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_batches WHERE mode='enabled')
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_units WHERE state='permitted'
  OR (attempt>0 AND state NOT IN ('deleted','accounted','retired')))`).Scan(&quiet)
	return quiet, err
}

const nasKEExactScopeSurvivorSHA = "bdd047f84430b8b6658e0e385092a0141d191b351ffbe9488ddf3e21e6562b27"

// Bind the exact authority used in the rolled-back preview. Unrelated live
// pilot spending, plan claims and writer progress are not authority changes.
type nasKEExactScopeAuthority struct {
	Schema       string `json:"schema"`
	SurvivorLoad int64  `json:"survivor_load_id"`
	SurvivorSHA  string `json:"survivor_sha256"`
	GSSLoad      int64  `json:"gss_load_id"`
	Best14Load   int64  `json:"best14_load_id"`
	Generation   string `json:"generation"`
	WindowsSHA   string `json:"windows_sha256"`
	FenceSHA     string `json:"writer_fence_sha256"`
	EndpointSHA  string `json:"endpoint_sha256"`
}

func readNASKEExactScopeAuthority(ctx context.Context, tx pgx.Tx) (nasKEExactScopeAuthority, error) {
	var a nasKEExactScopeAuthority
	var empty, epoch, rawEmpty bool
	err := tx.QueryRow(ctx, `SELECT (SELECT max(version) FROM schema_migrations),
 l.id,l.survivors_sha256,(SELECT max(id) FROM nas_cleanup_gss_roster_loads),
 nas_cleanup_best14_current(),(SELECT generation FROM gss_public_generation_pin),
 encode(sha256(convert_to((SELECT jsonb_agg(to_jsonb(w) ORDER BY stream_id)::text FROM nas_cleanup_day_window_all() w),'UTF8')),'hex'),
 encode(sha256(convert_to((SELECT to_jsonb(f)::text FROM r2_retirement_writer_fences f WHERE bucket='stoarama'),'UTF8')),'hex'),
 (SELECT endpoint_sha256 FROM r2_retirement_writer_fences WHERE bucket='stoarama'),
 NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope),
 EXISTS(SELECT 1 FROM nas_media_keep20_epoch WHERE connection_id=13),
 NOT EXISTS(SELECT 1 FROM storage_survivor_reservations WHERE nas_ke_raw)
 FROM nas_cleanup_ke_survivor_loads l WHERE l.id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads)
 AND l.outputs=13424 AND l.clips=91517 AND l.covers=91517`).Scan(
		&a.Schema, &a.SurvivorLoad, &a.SurvivorSHA, &a.GSSLoad, &a.Best14Load,
		&a.Generation, &a.WindowsSHA, &a.FenceSHA, &a.EndpointSHA, &empty, &epoch, &rawEmpty)
	if err != nil || !empty || !epoch || !rawEmpty || a.SurvivorSHA != nasKEExactScopeSurvivorSHA ||
		a.GSSLoad <= 0 || a.Best14Load <= 0 || !nasKELowerHex(a.WindowsSHA, 32) || !nasKELowerHex(a.FenceSHA, 32) || !nasKELowerHex(a.EndpointSHA, 32) {
		return a, errors.New("KE source scope requires unchanged reviewed survivor load, empty scope/raw reservations, live window authority and active R2 fence")
	}
	return a, nil
}

// Both paths run the actual immutable 0319 statement trigger. No SQL model of
// its contributor, window or custody predicates is used.
func insertNASKEExactScope(ctx context.Context, tx pgx.Tx, rows []nasKEExactScopeRow) (time.Duration, error) {
	start := time.Now()
	// COPY into a temporary table and insert exactly one statement into the
	// guarded scope. Its trigger validates the canonical digest and all rows.
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE nas_ke_exact_scope_import
 (clip_id bigint, recording_id bigint, stream_id bigint, local_date date, size_bytes bigint, sha256 text, relative_path text) ON COMMIT DROP`); err != nil {
		return 0, errors.New("KE source scope import unavailable")
	}
	n, err := tx.CopyFrom(ctx, pgx.Identifier{"nas_ke_exact_scope_import"},
		[]string{"clip_id", "recording_id", "stream_id", "local_date", "size_bytes", "sha256", "relative_path"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			return []any{r.clip, r.recording, r.stream, r.date, r.size, r.sha, r.relative}, nil
		}))
	if err != nil || n != int64(len(rows)) {
		return 0, errors.New("KE source scope roster copy failed")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_ke_source_scope
 (clip_id,recording_id,stream_id,local_date,size_bytes,sha256,relative_path,survivor_load_id)
 SELECT i.*,(SELECT max(id) FROM nas_cleanup_ke_survivor_loads) FROM nas_ke_exact_scope_import i`); err != nil {
		return 0, fmt.Errorf("KE source scope refused: %w", err)
	}
	return time.Since(start), nil
}

// Compare every distinct object identity, not merely the key count. Sorting
// in Go makes the report independent of the database's collation.
func nasKEExactScopeCovers(ctx context.Context, tx pgx.Tx, keep []byte) ([]nasKESurvivorRow, string, error) {
	// Require both K reasons for the entire distinct cover set.
	covers, err := tx.Query(ctx, `SELECT DISTINCT k.object_key,k.size_bytes,k.sha256,k.etag
 FROM nas_cleanup_ke_source_scope s JOIN nas_cleanup_ke_survivors k ON k.clip_id=s.clip_id
 WHERE k.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads)`)
	if err != nil {
		return nil, "", errors.New("KE source scope cover query failed")
	}
	var outputs []nasKESurvivorRow
	for covers.Next() {
		var row nasKESurvivorRow
		if err := covers.Scan(&row.Key, &row.Size, &row.SHA256, &row.ETag); err != nil {
			covers.Close()
			return nil, "", errors.New("KE source scope cover query failed")
		}
		outputs = append(outputs, row)
	}
	covers.Close()
	if err := covers.Err(); err != nil || len(outputs) != nasKEExactScopeKeys {
		return nil, "", errors.New("KE source scope cover count differs from reviewed 6779 keys")
	}
	sort.Slice(outputs, func(i, j int) bool { return outputs[i].Key < outputs[j].Key })
	for i := 1; i < len(outputs); i++ {
		if outputs[i-1].Key == outputs[i].Key {
			return nil, "", errors.New("KE source scope cover identity conflict")
		}
	}
	if err := nasKEExactScopeKeep(keep, outputs); err != nil {
		return nil, "", err
	}
	digest, err := nasKEExactScopeCoverSHA(outputs)
	return outputs, digest, err
}

func nasKEExactScopeCoverSHA(outputs []nasKESurvivorRow) (string, error) {
	encoded, err := json.Marshal(outputs)
	if err != nil {
		return "", errors.New("KE source scope cover digest failed")
	}
	return nasKESurvivorSHA(encoded), nil
}

const nasKEExactScopePreviewPhase = "KE_SOURCE_SCOPE_DRY_RUN_ROLLED_BACK"

type nasKEExactScopePreview struct {
	Phase      string                    `json:"phase"`
	RosterSHA  string                    `json:"roster_sha256"`
	KeepSHA    string                    `json:"keep_sha256"`
	CoverSHA   string                    `json:"cover_sha256"`
	CoverKeys  int                       `json:"cover_keys"`
	CohortSHA  string                    `json:"cohort_sha256"`
	LiveProof  string                    `json:"live_proof_sha256"`
	Authority  nasKEExactScopeAuthority  `json:"authority"`
	ObservedAt time.Time                 `json:"observed_at"`
	Quiet      bool                      `json:"quiet_at_snapshot"`
	InsertMS   int64                     `json:"copy_insert_ms"`
	Report     api.NASKEExactScopeReport `json:"report"`
}

func readNASKEExactScopePreview(raw []byte, expected string, keep []byte) (nasKEExactScopePreview, error) {
	var p nasKEExactScopePreview
	if _, err := nasRosterSHA(expected, nasKESurvivorSHA(raw), "KE source scope dry-run file"); err != nil {
		return p, err
	}
	if err := json.Unmarshal(raw, &p); err != nil || p.Phase != nasKEExactScopePreviewPhase ||
		p.RosterSHA != nasKEExactScopeSHA || p.KeepSHA != nasKESurvivorSHA(keep) ||
		p.CohortSHA != nasKEExactScopeCohortSHA || p.LiveProof != nasKEExactScopeProofSHA ||
		!nasKELowerHex(p.CoverSHA, 32) || p.CoverKeys != nasKEExactScopeKeys ||
		p.Authority.SurvivorSHA != nasKEExactScopeSurvivorSHA || p.ObservedAt.IsZero() ||
		p.Authority.Schema == "" || !nasKELowerHex(p.Authority.EndpointSHA, 32) ||
		!validNASKEExactScopeReport(p.Report) || p.Report.EligibleDays <= 0 {
		return p, errors.New("KE source scope needs the reviewed complete rolled-back preview for this roster and K")
	}
	return p, nil
}

// Validate the report's exact reviewed scope and its accounting. The digest
// covers every byte of the operator-reviewed file, including refusals.
func validNASKEExactScopeReport(r api.NASKEExactScopeReport) bool {
	if len(r.Days) != nasKEExactScopeDays || r.PilotUnits < 0 || r.PilotBytes < 0 {
		return false
	}
	var clips, bytes, eligibleClips, eligibleBytes, sidecars int64
	eligibleDays := 0
	days := map[string]bool{}
	for _, d := range r.Days {
		id := fmt.Sprintf("%d\t%s\t%s", d.StreamID, d.Date, d.Dir)
		if days[id] || d.StreamID <= 0 || d.Clips <= 0 || d.Bytes <= 0 || d.Sidecars < 0 {
			return false
		}
		days[id] = true
		clips += d.Clips
		bytes += d.Bytes
		if d.Refusal == "" {
			eligibleDays++
			eligibleClips += d.Clips
			eligibleBytes += d.Bytes
			sidecars += d.Sidecars
		}
	}
	return clips == nasKEExactScopeClips && bytes == nasKEExactScopeBytes &&
		eligibleDays == r.EligibleDays && eligibleClips == r.EligibleClips &&
		eligibleBytes == r.EligibleBytes && sidecars == r.SidecarBytes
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
	dry := fs.Bool("dry-run", false, "rollback after snapshot proof")
	apply := fs.Bool("apply", false, "commit the reviewed scope")
	proofPath := fs.String("dry-run-proof", "", "reviewed dry-run JSON file, required for apply")
	expectedReport := fs.String("expected-dry-run-sha256", "", "SHA256 of exact reviewed dry-run JSON file, required for apply")
	if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *dry == *apply || *rosterPath == "" || *keepPath == "" ||
		(*apply && (*proofPath == "" || !nasKELowerHex(*expectedReport, 32))) ||
		(*dry && (*proofPath != "" || *expectedReport != "")) {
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
	ctx, cancel := context.WithTimeout(ctx, 12*time.Minute)
	defer cancel()
	pool, err := r2RetireOpenPool(ctx, cfg, false)
	if err != nil {
		log.Fatal("database unavailable")
	}
	defer pool.Close()
	if *dry {
		if err := cfg.ValidateR2(); err != nil || cfg.R2Bucket != "stoarama" {
			log.Fatal("dataset storage unavailable")
		}
		store, err := r2.New(ctx, r2.Config{AccountID: cfg.R2AccountID, AccessKey: cfg.R2AccessKeyID, SecretKey: cfg.R2SecretAccessKey,
			Region: cfg.R2Region, Bucket: cfg.R2Bucket, Endpoint: cfg.R2Endpoint})
		if err != nil {
			log.Fatal("dataset storage unavailable")
		}
		p, err := previewNASKEExactScope(ctx, pool, rows, keep, store)
		if err != nil {
			log.Fatal(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(p); err != nil {
			log.Fatal("KE source scope preview output failed")
		}
		return
	}
	proof, err := os.ReadFile(*proofPath)
	if err != nil {
		log.Fatal("KE source scope dry-run proof unreadable")
	}
	p, err := readNASKEExactScopePreview(proof, *expectedReport, keep)
	if err != nil {
		log.Fatal(err)
	}
	if err := applyNASKEExactScope(ctx, pool, rows, keep, p); err != nil {
		log.Fatal(err)
	}
	_ = json.NewEncoder(os.Stdout).Encode(map[string]any{
		"phase": "KE_SOURCE_SCOPE_LOADED", "roster_sha256": p.RosterSHA, "keep_sha256": p.KeepSHA,
		"cover_sha256": p.CoverSHA, "authority": p.Authority, "dry_run_sha256": *expectedReport,
		"clips": nasKEExactScopeClips, "scope_days": nasKEExactScopeDays, "media_bytes": nasKEExactScopeBytes,
	})
}

// Preview never commits. It uses a single snapshot, including the real
// uncommitted INSERT, to measure and report eligibility. Other sessions keep
// seeing an empty scope. Do not run alongside schema deployment.
func previewNASKEExactScope(ctx context.Context, pool *pgxpool.Pool, rows []nasKEExactScopeRow, keep []byte, store *r2.Client) (nasKEExactScopePreview, error) {
	p := nasKEExactScopePreview{RosterSHA: nasKEExactScopeSHA, KeepSHA: nasKESurvivorSHA(keep),
		CohortSHA: nasKEExactScopeCohortSHA, LiveProof: nasKEExactScopeProofSHA}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return p, err
	}
	defer tx.Rollback(ctx)
	p.Authority, err = readNASKEExactScopeAuthority(ctx, tx)
	if err != nil {
		return p, err
	}
	if store.EndpointSHA256() != p.Authority.EndpointSHA {
		return p, errors.New("KE source scope R2 endpoint differs from the active fence")
	}
	p.ObservedAt = time.Now().UTC()
	p.Quiet, err = nasKEExactScopeQuiet(ctx, tx)
	if err != nil {
		return p, err
	}
	elapsed, err := insertNASKEExactScope(ctx, tx, rows)
	if err != nil {
		return p, err
	}
	p.InsertMS = elapsed.Milliseconds()
	outputs, coverSHA, err := nasKEExactScopeCovers(ctx, tx, keep)
	if err != nil {
		return p, err
	}
	// HEAD every cover even for a day that another predicate refuses.
	if err := nasKESurvivorHeads(ctx, store, outputs); err != nil {
		return p, err
	}
	p.CoverSHA, p.CoverKeys = coverSHA, len(outputs)
	p.Report, err = api.NASKEExactScopeDryRun(ctx, tx, store)
	if err != nil {
		return p, err
	}
	if !validNASKEExactScopeReport(p.Report) {
		return p, errors.New("KE source scope dry-run accounting differs from exact roster")
	}
	if err := tx.Rollback(ctx); err != nil {
		return p, errors.New("KE source scope dry-run rollback failed")
	}
	p.Phase = nasKEExactScopePreviewPhase
	return p, nil
}

// No R2 calls or re-running the day report under authority locks. The INSERT
// trigger validates every current row and the exact contributors. Normal day
// admission, enable and permit still prove every live hold, bound and HEAD.
func applyNASKEExactScope(ctx context.Context, pool *pgxpool.Pool, rows []nasKEExactScopeRow, keep []byte, p nasKEExactScopePreview) error {
	// Bound the actual writer hold, independently of the longer preview.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := lockNASKEExactScope(ctx, tx); err != nil {
		return err
	}
	quiet, err := nasKEExactScopeQuiet(ctx, tx)
	if err != nil || !quiet {
		return errors.New("KE source scope needs a quiet reconciled day lane")
	}
	var active bool
	if err := tx.QueryRow(ctx, `SELECT active FROM nas_cleanup_maintenance WHERE singleton FOR SHARE`).Scan(&active); err != nil || active {
		return errors.New("KE source scope maintenance gate unavailable or active")
	}
	a, err := readNASKEExactScopeAuthority(ctx, tx)
	if err != nil {
		return err
	}
	if a != p.Authority {
		return errors.New("KE source scope authority changed since the reviewed preview")
	}
	if _, err := insertNASKEExactScope(ctx, tx, rows); err != nil {
		return err
	}
	_, coverSHA, err := nasKEExactScopeCovers(ctx, tx, keep)
	if err != nil {
		return err
	}
	if coverSHA != p.CoverSHA {
		return errors.New("KE source scope cover identities changed since the reviewed preview")
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("KE source scope commit failed")
	}
	return nil
}
