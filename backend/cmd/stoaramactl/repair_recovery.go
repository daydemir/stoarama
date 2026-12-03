package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const exactRepairManifestSHA = "7b31227be66347e926ce3213c9c4d44b35cd6d803162330f6c10bd880d3496b0"
const exactRepairCount = 5037
const repairManifestHeader = "clip_id\toriginal_key\toriginal_size\toriginal_sha256\trepaired_key\trepaired_size\trepaired_sha256\tkind\tnew_repair_frames\tnew_repair_duration_us\tnew_repair_parser_commit"
const repairRecoveryUsage = "repair-recovery scope --manifest FILE --sha256 PIN [--apply] | fetch --manifest-sha256 PIN --clip-id N --output FILE | put --manifest-sha256 PIN --clip-id N --input FILE | settle --manifest-sha256 PIN --intent-id N --apply | close --manifest-sha256 PIN --apply"

type repairManifestRow struct {
	clipID, originalSize, repairedSize                       int64
	originalKey, originalSHA, repairedKey, repairedSHA, kind string
	frames, durationUS                                       *int64
	parserCommit                                             *string
}

func exactPositive(raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != raw {
		return 0, errors.New("noncanonical positive integer")
	}
	return n, nil
}

func repairHex(s string, n int) bool {
	if len(s) != n || s != strings.ToLower(s) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func parseExactRepairManifest(blob []byte, pin string, count int) ([]repairManifestRow, error) {
	sum := sha256.Sum256(blob)
	if hex.EncodeToString(sum[:]) != pin || len(blob) > 5*1024*1024 {
		return nil, errors.New("repair manifest digest mismatch")
	}
	lines := bytes.Split(blob, []byte("\n"))
	if len(lines) != count+2 || string(lines[0]) != repairManifestHeader || len(lines[len(lines)-1]) != 0 {
		return nil, errors.New("repair manifest header, count or LF mismatch")
	}
	rows := make([]repairManifestRow, 0, count)
	keys := make(map[string]bool, count)
	var previous int64
	for i, line := range lines[1 : len(lines)-1] {
		c := strings.Split(string(line), "\t")
		if len(c) != 11 || bytes.ContainsAny(line, "\r\x00") {
			return nil, fmt.Errorf("invalid repair manifest row %d", i+1)
		}
		id, e1 := exactPositive(c[0])
		orig, e2 := exactPositive(c[2])
		rep, e3 := exactPositive(c[5])
		if e1 != nil || e2 != nil || e3 != nil || id <= previous || c[1] == "" || strings.HasPrefix(c[1], "repaired/") || c[4] != "repaired/"+c[1] ||
			keys[c[4]] || rep > r2.MaxConditionalPutBytes || !repairHex(c[3], 64) || !repairHex(c[6], 64) {
			return nil, fmt.Errorf("invalid exact repair identity at row %d", i+1)
		}
		row := repairManifestRow{clipID: id, originalKey: c[1], originalSize: orig, originalSHA: c[3], repairedKey: c[4], repairedSize: rep, repairedSHA: c[6], kind: c[7]}
		switch row.kind {
		case "historical_restore":
			if c[8] != "" || c[9] != "" || c[10] != "" {
				return nil, errors.New("unexpected new-repair proof")
			}
		case "new_repair":
			frames, e1 := exactPositive(c[8])
			duration, e2 := exactPositive(c[9])
			if e1 != nil || e2 != nil || duration < 1000000 || duration > 60000000 || !repairHex(c[10], 40) {
				return nil, errors.New("invalid new-repair proof")
			}
			row.frames, row.durationUS, row.parserCommit = &frames, &duration, &c[10]
		default:
			return nil, errors.New("invalid repair kind")
		}
		previous = id
		keys[c[4]] = true
		rows = append(rows, row)
	}
	return rows, nil
}

func repairPool(ctx context.Context) (*pgxpool.Pool, error) {
	// No DSN in argv or logs, and intentionally do not read DATABASE_URL.
	if os.Getenv("PGHOST") == "" || os.Getenv("PGUSER") == "" || os.Getenv("PGDATABASE") == "" {
		return nil, errors.New("repair recovery requires explicit PG* connection environment")
	}
	pcfg, err := pgxpool.ParseConfig("")
	if err != nil {
		return nil, errors.New("invalid PG* configuration")
	}
	pcfg.MaxConns = 2
	pcfg.ConnConfig.RuntimeParams["application_name"] = "stoarama-exact-repair"
	pcfg.ConnConfig.RuntimeParams["statement_timeout"] = "300s"
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, errors.New("repair DB unavailable")
	}
	var database, role, isolation string
	if err = pool.QueryRow(ctx, `SELECT current_database(),current_user,current_setting('transaction_isolation')`).Scan(&database, &role, &isolation); err != nil || database != "stoarama" || role != "stoarama" || isolation != "read committed" {
		pool.Close()
		return nil, errors.New("repair DB identity or isolation refused")
	}
	return pool, nil
}

func installRepairScope(ctx context.Context, pool *pgxpool.Pool, c *r2.Client, rows []repairManifestRow, apply bool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return errors.New("repair scope transaction unavailable")
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, `CREATE TEMP TABLE repair_stage (LIKE repair_recovery_scope INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return errors.New("repair scope migration unavailable")
	}
	cols := []string{"clip_id", "bucket", "endpoint_sha256", "original_key", "original_size", "original_sha256", "repaired_key", "repaired_size", "repaired_sha256", "kind", "new_repair_frames", "new_repair_duration_us", "new_repair_parser_commit"}
	copyRows := make([][]any, 0, len(rows))
	for _, r := range rows {
		copyRows = append(copyRows, []any{r.clipID, c.Bucket(), c.EndpointSHA256(), r.originalKey, r.originalSize, r.originalSHA, r.repairedKey, r.repairedSize, r.repairedSHA, r.kind, r.frames, r.durationUS, r.parserCommit})
	}
	n, err := tx.CopyFrom(ctx, pgx.Identifier{"repair_stage"}, cols, pgx.CopyFromRows(copyRows))
	if err != nil || n != int64(len(rows)) {
		return errors.New("repair scope staging refused")
	}
	tag, err := tx.Exec(ctx, `INSERT INTO repair_recovery_scope (`+strings.Join(cols, ",")+`) SELECT `+strings.Join(cols, ",")+` FROM repair_stage ORDER BY clip_id`)
	if err != nil || tag.RowsAffected() != int64(len(rows)) {
		return errors.New("exact repair scope admission refused")
	}
	if apply {
		if err = tx.Commit(ctx); err != nil {
			return errors.New("repair scope commit unverified")
		}
	}
	fmt.Printf("repair_scope rows=%d applied=%t\n", len(rows), apply)
	return nil
}

func lookupRepairScope(ctx context.Context, pool *pgxpool.Pool, c *r2.Client, clipID int64) (repairManifestRow, error) {
	var row repairManifestRow
	row.clipID = clipID
	err := pool.QueryRow(ctx, `SELECT s.original_key,s.original_size,s.original_sha256,s.repaired_key,s.repaired_size,s.repaired_sha256
		FROM repair_recovery_scope s JOIN recording_clips c ON c.id=s.clip_id
		JOIN r2_retirement_writer_fences f ON f.bucket=s.bucket AND f.endpoint_sha256=s.endpoint_sha256
		WHERE s.clip_id=$1 AND s.bucket=$2 AND s.endpoint_sha256=$3
		AND c.bucket=s.bucket AND c.object_key=s.original_key AND c.size_bytes=s.original_size AND c.sha256=s.original_sha256 AND c.purged_at IS NULL
		AND NOT EXISTS(SELECT 1 FROM repair_recovery_closed)`, clipID, c.Bucket(), c.EndpointSHA256()).Scan(&row.originalKey, &row.originalSize, &row.originalSHA, &row.repairedKey, &row.repairedSize, &row.repairedSHA)
	if err != nil {
		return row, errors.New("exact repair scope or source catalog refused")
	}
	return row, nil
}

func fetchRepairOriginal(ctx context.Context, c *r2.Client, row repairManifestRow, out string) error {
	rc, err := c.OpenExactRepairSource(ctx, row.originalKey, row.originalSize)
	if err != nil {
		return err
	}
	defer rc.Close()
	f, err := os.OpenFile(out, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return errors.New("exclusive original scratch create refused")
	}
	verified := false
	defer func() {
		f.Close()
		if !verified {
			os.Remove(out)
		}
	}()
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, hash), io.LimitReader(rc, row.originalSize+1))
	if err != nil || n != row.originalSize || hex.EncodeToString(hash.Sum(nil)) != row.originalSHA {
		return errors.New("original byte identity mismatch")
	}
	if f.Sync() != nil || f.Close() != nil {
		return errors.New("original scratch not durable")
	}
	verified = true
	fmt.Printf("original_verified clip_id=%d bytes=%d sha256=%s\n", row.clipID, row.originalSize, row.originalSHA)
	return nil
}

func putRepairFile(ctx context.Context, c *r2.Client, row repairManifestRow, input string) error {
	f, err := os.Open(input)
	if err != nil {
		return errors.New("repair input unavailable")
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() != row.repairedSize {
		return errors.New("repair input size mismatch")
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, row.repairedSize+1))
	if err != nil || n != row.repairedSize || hex.EncodeToString(h.Sum(nil)) != row.repairedSHA {
		return errors.New("repair input checksum mismatch; no PUT")
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return errors.New("repair input seek failed")
	}
	bound, err := c.ForRepairRecovery(row.clipID)
	if err != nil {
		return err
	}
	_, created, err := bound.PutReaderIfAbsentVerified(ctx, row.repairedKey, "video/mp4", f, row.repairedSize, row.repairedSHA)
	if err != nil {
		return err
	}
	fmt.Printf("repair_verified clip_id=%d bytes=%d sha256=%s created=%t\n", row.clipID, row.repairedSize, row.repairedSHA, created)
	return nil
}

func runRepairRecovery(ctx context.Context, cfg config.Config, args []string) {
	if len(args) == 0 {
		log.Fatal(repairRecoveryUsage)
	}
	fs := flag.NewFlagSet("repair-recovery "+args[0], flag.ExitOnError)
	pinName := "manifest-sha256"
	if args[0] == "scope" {
		pinName = "sha256"
	}
	pin := fs.String(pinName, "", "exact reviewed manifest SHA-256")
	manifest := fs.String("manifest", "", "canonical reviewed TSV")
	clipID := fs.Int64("clip-id", 0, "exact repair clip")
	op := fs.Int64("intent-id", 0, "exact stopped repair intent")
	input := fs.String("input", "", "verified local repaired scratch file")
	out := fs.String("output", "", "exclusive original scratch path")
	apply := fs.Bool("apply", false, "explicit apply")
	fs.Parse(args[1:])
	if *pin != exactRepairManifestSHA || fs.NArg() != 0 {
		log.Fatal(repairRecoveryUsage)
	}
	switch args[0] {
	case "scope":
		if *manifest == "" || *clipID != 0 || *op != 0 || *input != "" || *out != "" {
			log.Fatal(repairRecoveryUsage)
		}
	case "fetch":
		if *clipID <= 0 || *out == "" || *manifest != "" || *op != 0 || *input != "" || *apply {
			log.Fatal(repairRecoveryUsage)
		}
	case "put":
		if *clipID <= 0 || *input == "" || *manifest != "" || *op != 0 || *out != "" || *apply {
			log.Fatal(repairRecoveryUsage)
		}
	case "settle":
		if *op <= 0 || !*apply || *manifest != "" || *clipID != 0 || *input != "" || *out != "" {
			log.Fatal(repairRecoveryUsage)
		}
	case "close":
		if !*apply || *manifest != "" || *clipID != 0 || *op != 0 || *input != "" || *out != "" {
			log.Fatal(repairRecoveryUsage)
		}
	default:
		log.Fatal(repairRecoveryUsage)
	}
	var rows []repairManifestRow
	var err error
	if args[0] == "scope" {
		f, e := os.Open(*manifest)
		if e != nil {
			log.Fatal("repair manifest unavailable")
		}
		blob, e := io.ReadAll(io.LimitReader(f, 5*1024*1024+1))
		f.Close()
		if e != nil {
			log.Fatal("repair manifest unavailable")
		}
		rows, err = parseExactRepairManifest(blob, exactRepairManifestSHA, exactRepairCount)
		if err != nil {
			log.Fatal(err)
		}
	}
	if args[0] == "fetch" || args[0] == "put" || args[0] == "settle" {
		budget := 210 * time.Second
		if args[0] == "put" {
			budget = r2.RepairRecoveryPutBudget
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	pool, err := repairPool(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	c, err := r2.New(ctx, archiveR2Config(cfg, pool))
	if err != nil {
		log.Fatal("repair R2 client unavailable")
	}
	switch args[0] {
	case "scope":
		err = installRepairScope(ctx, pool, c, rows, *apply)
	case "fetch", "put":
		var row repairManifestRow
		row, err = lookupRepairScope(ctx, pool, c, *clipID)
		if err == nil {
			if args[0] == "fetch" {
				err = fetchRepairOriginal(ctx, c, row, *out)
			} else {
				err = putRepairFile(ctx, c, row, *input)
			}
		}
	case "settle":
		err = c.SettleRepairRecoveryIntent(ctx, *op)
		if err == nil {
			fmt.Printf("repair_intent_settled id=%d\n", *op)
		}
	case "close":
		_, err = pool.Exec(ctx, `INSERT INTO repair_recovery_closed(singleton) VALUES(true)`)
		if err != nil {
			err = errors.New("repair admission close refused")
		} else {
			fmt.Println("repair_admission_closed")
		}
	}
	if err != nil {
		log.Fatal(err)
	}
}
