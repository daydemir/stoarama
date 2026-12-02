package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strings"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const r2RetirementRestorationUsage = `usage:
  stoaramactl r2-retirement-restoration record --retirement-id N --operator NAME --reason TEXT [--apply]
      Reads the retired object back from R2 in full. Only when its size and
      sha256 equal the retirement's does --apply record the restoration (0311)
      with the ETag and version read; without --apply it only verifies. A NAS
      delivery copy of that exact object is then no longer vetoed by the
      retirement. Nothing is written to R2 or the NAS.`

// r2RestorationReader is the read-only R2 surface the proof needs.
type r2RestorationReader interface {
	Bucket() string
	Head(ctx context.Context, key string) (r2.ObjectHead, error)
	OpenExact(ctx context.Context, key, etag, versionID string) (io.ReadCloser, error)
}

type r2RetirementRestoration struct {
	RetirementID int64  `json:"retirement_id"`
	Bucket       string `json:"bucket"`
	ObjectKey    string `json:"object_key"`
	SizeBytes    int64  `json:"size_bytes"`
	SHA256       string `json:"sha256"`
	ETag         string `json:"etag"`
	VersionID    string `json:"version_id"`
	Recorded     bool   `json:"recorded"`
}

// proveR2RetirementRestoration reads the retired object back in full, pinned to
// the ETag and version its HEAD returned, and fails unless the bytes are the
// retirement's.
func proveR2RetirementRestoration(ctx context.Context, rd r2RestorationReader, r *r2RetirementRestoration) error {
	if r.Bucket != rd.Bucket() {
		return fmt.Errorf("retirement %d is in bucket %q, not %q", r.RetirementID, r.Bucket, rd.Bucket())
	}
	head, err := rd.Head(ctx, r.ObjectKey)
	if err != nil {
		return fmt.Errorf("retirement %d: R2 object unavailable: %w", r.RetirementID, err)
	}
	if strings.TrimSpace(head.ETag) == "" || head.SizeBytes != r.SizeBytes {
		return fmt.Errorf("retirement %d: R2 size %d, retired %d", r.RetirementID, head.SizeBytes, r.SizeBytes)
	}
	body, err := rd.OpenExact(ctx, r.ObjectKey, head.ETag, head.VersionID)
	if err != nil {
		return fmt.Errorf("retirement %d: R2 read failed: %w", r.RetirementID, err)
	}
	h := sha256.New()
	n, copyErr := io.Copy(h, body)
	if closeErr := body.Close(); copyErr == nil {
		copyErr = closeErr
	}
	if copyErr != nil {
		return fmt.Errorf("retirement %d: R2 read failed: %w", r.RetirementID, copyErr)
	}
	if n != r.SizeBytes || hex.EncodeToString(h.Sum(nil)) != r.SHA256 {
		return fmt.Errorf("retirement %d: R2 bytes differ from the retired object", r.RetirementID)
	}
	r.ETag, r.VersionID = head.ETag, head.VersionID
	return nil
}

const r2RetirementRestorationSQL = `SELECT t.id,t.bucket,t.object_key,t.size_bytes,t.sha256 FROM r2_object_retirements t WHERE t.id=$1`

func recordR2RetirementRestoration(ctx context.Context, pool *pgxpool.Pool, rd r2RestorationReader, id int64, operator, reason string, apply bool) (r2RetirementRestoration, error) {
	var r r2RetirementRestoration
	if err := pool.QueryRow(ctx, r2RetirementRestorationSQL, id).Scan(&r.RetirementID, &r.Bucket, &r.ObjectKey, &r.SizeBytes, &r.SHA256); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return r, fmt.Errorf("retirement %d not found", id)
		}
		return r, errors.New("retirement read failed")
	}
	if err := proveR2RetirementRestoration(ctx, rd, &r); err != nil || !apply {
		return r, err
	}
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		// The retirement must still name the bytes just read.
		var same bool
		if err := tx.QueryRow(ctx, `SELECT bucket=$2 AND object_key=$3 AND size_bytes=$4 AND sha256=$5 FROM r2_object_retirements WHERE id=$1 FOR SHARE`,
			r.RetirementID, r.Bucket, r.ObjectKey, r.SizeBytes, r.SHA256).Scan(&same); err != nil || !same {
			return errors.New("retirement changed while it was read")
		}
		_, err := tx.Exec(ctx, `INSERT INTO r2_retirement_restorations(retirement_id,etag,version_id,operator,reason) VALUES($1,$2,$3,$4,$5)`,
			r.RetirementID, r.ETag, r.VersionID, operator, reason)
		return err
	})
	if err != nil {
		return r, fmt.Errorf("retirement %d: restoration not recorded: %w", id, err)
	}
	r.Recorded = true
	return r, nil
}

func runR2RetirementRestoration(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 || args[0] != "record" {
		log.Fatal(r2RetirementRestorationUsage)
	}
	fs := flag.NewFlagSet("r2-retirement-restoration record", flag.ExitOnError)
	id := fs.Int64("retirement-id", 0, "r2_object_retirements.id")
	operator := fs.String("operator", "", "who records it")
	reason := fs.String("reason", "", "why the object was restored")
	apply := fs.Bool("apply", false, "record the restoration")
	_ = fs.Parse(args[1:])
	if *id <= 0 || strings.TrimSpace(*operator) == "" || strings.TrimSpace(*reason) == "" || fs.NArg() != 0 {
		log.Fatal(r2RetirementRestorationUsage)
	}
	pool, err := r2RetireOpenPool(ctx, cfg, !*apply)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	rd, err := nasGSSRegistryClient(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	out, err := recordR2RetirementRestoration(ctx, pool, rd, *id, *operator, *reason, *apply)
	if err != nil {
		log.Fatal(err)
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
}
