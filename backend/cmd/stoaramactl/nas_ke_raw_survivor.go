package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// An exact, separately reviewed batch. A dry-run has no DB writes; apply is
// an explicit permanent custody reservation, not a new day permit. Batches
// are bounded so a full R2 byte proof and a short writer-fenced admission
// do not monopolize the repair lane or hold a long transaction.
const (
	nasKERawMaxRows     = 256
	nasKERawMaxBytes    = int64(16 << 30)
	nasKERawProofBudget = 4 * time.Minute
	nasKERawReadTimeout = 45 * time.Second
)

type nasKERawRow struct {
	ClipID      int64  `json:"clip_id"`
	RecordingID int64  `json:"recording_id"`
	StreamID    int64  `json:"stream_id"`
	Path        string `json:"relative_path"`
	Day         string `json:"local_date"`
	Bucket      string `json:"bucket"`
	Key         string `json:"object_key"`
	Size        int64  `json:"size_bytes"`
	SHA256      string `json:"sha256"`
	ETag        string `json:"etag"`
}

type nasKERawProofRow struct {
	nasKERawRow
	HeadStatus int    `json:"head_status"`
	HeadSize   int64  `json:"head_size"`
	HeadETag   string `json:"head_etag"`
	ReadSHA256 string `json:"read_sha256"`
}

type nasKERawProof struct {
	RosterSHA256   string             `json:"roster_sha256"`
	KSHA256        string             `json:"k_sha256"`
	EndpointSHA256 string             `json:"endpoint_sha256"`
	Survivors      []nasKERawProofRow `json:"survivor_rows"`
}

func parseNASKERawRows(r io.Reader) ([]nasKERawRow, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), 16<<10)
	var rows []nasKERawRow
	keys, ids := map[string]bool{}, map[int64]bool{}
	var total int64
	for sc.Scan() {
		var row nasKERawRow
		d := json.NewDecoder(bytes.NewReader(sc.Bytes()))
		d.DisallowUnknownFields()
		if err := d.Decode(&row); err != nil || d.Decode(new(any)) != io.EOF {
			return nil, errors.New("raw survivor row is not one exact JSON object")
		}
		if !nasKERawIdentityValid(row) || !nasKELowerHex(row.SHA256, 32) || keys[row.Key] || ids[row.ClipID] {
			return nil, fmt.Errorf("raw survivor row %d has invalid or duplicate identity (single-part etag required)", len(rows)+1)
		}
		total += row.Size
		rows = append(rows, row)
		if len(rows) > nasKERawMaxRows || total > nasKERawMaxBytes {
			return nil, errors.New("raw survivor batch exceeds bounded rows or bytes")
		}
		keys[row.Key], ids[row.ClipID] = true, true
	}
	if sc.Err() != nil || len(rows) == 0 {
		return nil, errors.New("raw survivor roster empty or unreadable")
	}
	return rows, nil
}

// Common canonical identity grammar, independent of the evidence class.
func nasKERawIdentityValid(row nasKERawRow) bool {
	day, err := time.Parse(time.DateOnly, row.Day)
	return err == nil && day.Year() >= 2020 && day.Year() < 2028 && row.ClipID > 0 && row.RecordingID > 0 && row.StreamID > 0 &&
		row.Bucket == "stoarama" && nasKEManagedKey(row.Key) && nasKERawSafePath(row.Key) && nasKERawSafePath(row.Path) &&
		row.Size > 0 && row.Size <= nasKERawMaxBytes && nasKELowerHex(row.ETag, 16)
}

func nasKERawSafePath(s string) bool {
	return s != "" && len(s) <= 1024 && path.Clean(s) == s && s != "." && s != ".." &&
		!strings.HasPrefix(s, "/") && !strings.HasPrefix(s, "../") && strings.TrimSpace(s) == s &&
		!strings.ContainsAny(s, "\\\t\r\n\x00")
}

// K is the exact reviewed gzipped key<TAB>reason,reason export. It is not
// authority at permit time; the permanent reservation is. Missing membership,
// duplicate key, malformed digest or unreadable input refuses the batch.
func nasKERawCheckK(file, expected string, rows []nasKERawRow) (string, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", errors.New("raw survivor K export unreadable")
	}
	defer f.Close()
	hash := sha256.New()
	z, err := gzip.NewReader(io.TeeReader(f, hash))
	if err != nil {
		return "", errors.New("raw survivor K export must be gzip")
	}
	defer z.Close()
	want := map[string]bool{}
	for _, row := range rows {
		want[row.Key] = false
	}
	sc := bufio.NewScanner(z)
	sc.Buffer(make([]byte, 0, 4096), 16<<10)
	for sc.Scan() {
		k, reasons, ok := strings.Cut(sc.Text(), "\t")
		if !ok {
			return "", errors.New("invalid K export row")
		}
		if prior, needed := want[k]; needed {
			if prior || !slices.Contains(strings.Split(reasons, ","), "ke_raw") {
				return "", errors.New("raw survivor K membership absent or ambiguous")
			}
			want[k] = true
		}
	}
	if sc.Err() != nil {
		return "", errors.New("raw survivor K export unreadable")
	}
	for _, present := range want {
		if !present {
			return "", errors.New("raw survivor K membership incomplete")
		}
	}
	return nasRosterSHA(expected, hex.EncodeToString(hash.Sum(nil)), "raw survivor K")
}

const nasKERawConflictsSQL = ` AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors c WHERE c.clip_id=x.clip_id
  AND c.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads))
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors c WHERE c.clip_id=x.clip_id AND ke_v3_key_left_r2(c.object_key))
 AND NOT EXISTS(SELECT 1 FROM storage_survivor_reservations s WHERE s.store='r2' AND (s.bucket,s.location)=(x.bucket,x.object_key))
 AND NOT EXISTS(SELECT 1 FROM r2_retirement_reservations s WHERE (s.bucket,s.object_key)=(x.bucket,x.object_key))
 AND NOT EXISTS(SELECT 1 FROM r2_object_retirements s WHERE (s.bucket,s.object_key)=(x.bucket,x.object_key))
 AND NOT EXISTS(SELECT 1 FROM r2_inverse_intents s WHERE (s.bucket,s.object_key)=(x.bucket,x.object_key))
 AND NOT EXISTS(SELECT 1 FROM r2_keep28_intents s WHERE (s.bucket,s.object_key)=(x.bucket,x.object_key))
 AND NOT EXISTS(SELECT 1 FROM r2_nonraw_intents s WHERE (s.bucket,s.object_key)=(x.bucket,x.object_key))
 AND NOT ke_v3_key_left_r2(x.object_key)`

// Catalogue and currently SHA-verified NAS inventory must agree exactly;
// pending or completed retirement and any existing reservation block a new
// approval. Never use a catalog SHA by itself as a proof of the remote bytes.
func nasKERawCheckRows(ctx context.Context, q r2RetireQuerier, rows []nasKERawRow, bucket, endpoint string) error {
	if bucket != "stoarama" {
		return errors.New("raw survivor bucket differs")
	}
	var drained bool
	if err := q.QueryRow(ctx, `SELECT r2_retirement_writes_blocked($1,$2)`, bucket, endpoint).Scan(&drained); err != nil || !drained {
		return errors.New("raw survivor requires the existing drained R2 writer fence")
	}
	raw, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	var valid int
	if err = q.QueryRow(ctx, `SELECT count(*) FROM jsonb_to_recordset($1::jsonb) AS x(
 clip_id bigint,recording_id bigint,stream_id bigint,relative_path text,local_date date,bucket text,object_key text,size_bytes bigint,sha256 text,etag text)
 WHERE nas_ke_raw_identity_valid(x.clip_id,x.recording_id,x.stream_id,x.relative_path,x.local_date,x.bucket,$2,x.object_key,x.size_bytes,x.sha256,x.etag)
`+nasKERawConflictsSQL, raw, endpoint).Scan(&valid); err != nil || valid != len(rows) {
		return errors.New("raw survivor batch has unproven current catalogue/NAS SHA, window, stitched cover, or retirement identity")
	}
	return nil
}

func nasKERawHead(ctx context.Context, store *r2.Client, row nasKERawRow) (r2.ObjectHead, error) {
	head, err := store.HeadRefusingRedirect(ctx, row.Key)
	if err != nil || head.SizeBytes != row.Size || head.ETag != row.ETag ||
		(head.SHA256Metadata != "" && !strings.EqualFold(head.SHA256Metadata, row.SHA256)) {
		return r2.ObjectHead{}, fmt.Errorf("raw survivor clip %d exact HEAD refused", row.ClipID)
	}
	return head, nil
}

func nasKERawProve(ctx context.Context, store *r2.Client, rows []nasKERawRow) ([]nasKERawProofRow, error) {
	budget, cancel := context.WithTimeout(ctx, nasKERawProofBudget)
	defer cancel()
	group, gctx := errgroup.WithContext(budget)
	group.SetLimit(8)
	out := make([]nasKERawProofRow, len(rows))
	for i, row := range rows {
		if gctx.Err() != nil {
			break
		}
		group.Go(func() error {
			c, done := context.WithTimeout(gctx, nasKERawReadTimeout)
			defer done()
			head, err := nasKERawHead(c, store, row)
			if err != nil {
				return err
			}
			body, err := store.OpenExactStrict(c, row.Key, row.ETag, head.VersionID, row.Size)
			if err != nil {
				return fmt.Errorf("raw survivor clip %d exact byte read refused", row.ClipID)
			}
			h := sha256.New()
			m := md5.New()
			n, err := io.Copy(io.MultiWriter(h, m), io.LimitReader(body, row.Size+1))
			closeErr := body.Close()
			digest := hex.EncodeToString(h.Sum(nil))
			if err != nil || closeErr != nil || n != row.Size || digest != row.SHA256 || hex.EncodeToString(m.Sum(nil)) != row.ETag {
				return fmt.Errorf("raw survivor clip %d exact SHA readback refused", row.ClipID)
			}
			after, err := nasKERawHead(c, store, row)
			if err != nil || after.VersionID != head.VersionID {
				return fmt.Errorf("raw survivor clip %d changed during readback", row.ClipID)
			}
			out[i] = nasKERawProofRow{nasKERawRow: row, HeadStatus: 200, HeadSize: after.SizeBytes, HeadETag: after.ETag, ReadSHA256: digest}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if budget.Err() != nil {
		return nil, errors.New("raw survivor proof incomplete")
	}
	for _, row := range out {
		if row.HeadStatus != 200 {
			return nil, errors.New("raw survivor proof incomplete")
		}
	}
	return out, nil
}

// Apply is intentionally separate from the dry-run. Reprove under the same
// existing writer transition lock used by permanent survivor reservations;
// no raw permit is minted here. On any mismatch, the entire batch rolls back.
func nasKERawReserve(ctx context.Context, tx pgx.Tx, store *r2.Client, rows []nasKERawRow, roster, k string) error {
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(7343226011187)`).Scan(&locked); err != nil || !locked {
		return errors.New("raw survivor reservation busy")
	}
	if err := nasKERawCheckRows(ctx, tx, rows, store.Bucket(), store.EndpointSHA256()); err != nil {
		return err
	}
	// HEAD the exact identity again while no ledger writer or direct delete
	// admission can race this transaction. Full SHA readback was completed
	// before taking the lock; the nonempty single-part ETag binds it.
	budget, cancel := context.WithTimeout(ctx, nasKESurvivorHeadBudget)
	defer cancel()
	group, gctx := errgroup.WithContext(budget)
	group.SetLimit(nasKESurvivorHeadWorkers)
	for _, row := range rows {
		group.Go(func() error {
			c, done := context.WithTimeout(gctx, nasKESurvivorHeadTimeout)
			defer done()
			_, err := nasKERawHead(c, store, row)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if budget.Err() != nil {
		return errors.New("raw survivor HEAD pass incomplete")
	}
	raw, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,etag,manifest_sha256,
 nas_ke_raw,nas_ke_recording_id,nas_ke_stream_id,nas_ke_relative_path,nas_ke_local_date,nas_ke_k_sha256)
 SELECT 'r2',x.bucket,$2,x.object_key,'raw',x.clip_id,x.size_bytes,x.sha256,x.etag,$3,
 true,x.recording_id,x.stream_id,x.relative_path,x.local_date,$4
 FROM jsonb_to_recordset($1::jsonb) AS x(clip_id bigint,recording_id bigint,stream_id bigint,relative_path text,local_date date,
 bucket text,object_key text,size_bytes bigint,sha256 text,etag text)`, raw, store.EndpointSHA256(), roster, k)
	if err != nil || tag.RowsAffected() != int64(len(rows)) {
		return errors.New("raw survivor reservation batch refused")
	}
	return nil
}

func runNASKERawSurvivors(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("nas-ke-survivors raw", flag.ExitOnError)
	file := fs.String("survivors", "", "reviewed raw survivor JSONL")
	expected := fs.String("expected-sha256", "", "reviewed roster SHA256")
	kfile := fs.String("k", "", "reviewed K keys.tsv.gz")
	ksha := fs.String("expected-k-sha256", "", "reviewed K SHA256")
	proofSHA := fs.String("expected-proof-sha256", "", "required reviewed dry-run proof SHA256 for apply")
	apply := fs.Bool("apply", false, "permanently reserve exactly this separately approved batch")
	if fs.Parse(args) != nil || fs.NArg() != 0 || *file == "" || *expected == "" || *kfile == "" || *ksha == "" ||
		(*apply && !nasKELowerHex(*proofSHA, 32)) || (!*apply && *proofSHA != "") {
		log.Fatal(nasKESurvivorsUsage)
	}
	f, err := os.Open(*file)
	if err != nil {
		log.Fatal("raw survivor roster unavailable")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 8<<20))
	f.Close()
	if err != nil || len(raw) >= 8<<20 {
		log.Fatal("raw survivor roster unreadable or oversized")
	}
	roster, err := nasRosterSHA(*expected, nasKESurvivorSHA(raw), "raw survivors")
	if err != nil {
		log.Fatal(err)
	}
	rows, err := parseNASKERawRows(bytes.NewReader(raw))
	if err != nil {
		log.Fatal(err)
	}
	k, err := nasKERawCheckK(*kfile, *ksha, rows)
	if err != nil {
		log.Fatal(err)
	}
	if cfg.ValidateR2() != nil {
		log.Fatal("dataset storage unavailable")
	}
	store, err := r2.New(ctx, r2.Config{AccountID: cfg.R2AccountID, AccessKey: cfg.R2AccessKeyID, SecretKey: cfg.R2SecretAccessKey, Region: cfg.R2Region, Bucket: cfg.R2Bucket, Endpoint: cfg.R2Endpoint})
	if err != nil {
		log.Fatal("dataset storage unavailable")
	}
	pool, err := r2RetireOpenPool(ctx, cfg, !*apply)
	if err != nil {
		log.Fatal("database unavailable")
	}
	defer pool.Close()
	if err = nasKERawCheckRows(ctx, pool, rows, store.Bucket(), store.EndpointSHA256()); err != nil {
		log.Fatal(err)
	}
	proved, err := nasKERawProve(ctx, store, rows)
	if err != nil {
		log.Fatal(err)
	}
	// Re-resolve catalogue and exact NAS SHA after the read-only proof.
	if err = nasKERawCheckRows(ctx, pool, rows, store.Bucket(), store.EndpointSHA256()); err != nil {
		log.Fatal(err)
	}
	proof := nasKERawProof{RosterSHA256: roster, KSHA256: k, EndpointSHA256: store.EndpointSHA256(), Survivors: proved}
	p, err := json.Marshal(proof)
	if err != nil {
		log.Fatal("raw survivor proof encoding failed")
	}
	digest := nasKESurvivorSHA(p)
	if *apply {
		if digest != *proofSHA {
			log.Fatal("raw survivor proof differs from the separately reviewed dry-run")
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			log.Fatal("raw survivor reservation transaction unavailable")
		}
		defer tx.Rollback(ctx)
		if err = nasKERawReserve(ctx, tx, store, rows, roster, k); err != nil {
			log.Fatal(err)
		}
		if err = tx.Commit(ctx); err != nil {
			log.Fatal("raw survivor reservation commit unconfirmed; inspect, do not retry blindly")
		}
	}
	_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"dry_run": !*apply, "reserved": *apply, "delete_authority": false,
		"proof_sha256": digest, "proof": proof})
}
