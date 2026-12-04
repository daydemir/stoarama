package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"sort"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// A different JSON type deliberately has no SHA input. The catalog SHA in the
// permanent reservation is metadata, not a freshly hashed survivor.
type nasKERawNameSizeRow struct {
	ClipID      int64  `json:"clip_id"`
	RecordingID int64  `json:"recording_id"`
	StreamID    int64  `json:"stream_id"`
	Path        string `json:"relative_path"`
	Day         string `json:"local_date"`
	Bucket      string `json:"bucket"`
	Key         string `json:"object_key"`
	Size        int64  `json:"size_bytes"`
	ETag        string `json:"etag"`
}

func (v nasKERawNameSizeRow) rawIdentity(catalogSHA string) nasKERawRow {
	return nasKERawRow{ClipID: v.ClipID, RecordingID: v.RecordingID, StreamID: v.StreamID, Path: v.Path, Day: v.Day,
		Bucket: v.Bucket, Key: v.Key, Size: v.Size, ETag: v.ETag, SHA256: catalogSHA}
}

type nasKERawNameSizeProofRow struct {
	nasKERawNameSizeRow
	CatalogSHA256Metadata   string    `json:"catalog_sha256_metadata"`
	HistoricalACKVerifiedAt time.Time `json:"historical_ack_verified_at"`
	HistoricalACKReceivedAt time.Time `json:"historical_ack_received_at"`
	HeadStatus              int       `json:"head_status"`
	HeadSize                int64     `json:"head_size"`
	HeadETag                string    `json:"head_etag"`
}
type nasKERawNameSizeProof struct {
	Identity       string                     `json:"identity"`
	SHA256Proven   bool                       `json:"sha256_proven"`
	RosterSHA256   string                     `json:"roster_sha256"`
	KSHA256        string                     `json:"k_sha256"`
	EndpointSHA256 string                     `json:"endpoint_sha256"`
	Survivors      []nasKERawNameSizeProofRow `json:"survivor_rows"`
}

func parseNASKERawNameSizeRows(r io.Reader) ([]nasKERawNameSizeRow, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), 16<<10)
	var rows []nasKERawNameSizeRow
	ids := map[int64]bool{}
	keys := map[string]bool{}
	paths := map[string]bool{}
	var total int64
	for sc.Scan() {
		var v nasKERawNameSizeRow
		d := json.NewDecoder(bytes.NewReader(sc.Bytes()))
		d.DisallowUnknownFields()
		if err := d.Decode(&v); err != nil || d.Decode(new(any)) != io.EOF {
			return nil, errors.New("name-size survivor row must be exact JSON without SHA provenance")
		}
		if !nasKERawIdentityValid(v.rawIdentity("")) || ids[v.ClipID] || keys[v.Key] || paths[v.Path] {
			return nil, errors.New("name-size survivor has invalid or ambiguous canonical identity")
		}
		ids[v.ClipID] = true
		keys[v.Key] = true
		paths[v.Path] = true
		total += v.Size
		rows = append(rows, v)
		if len(rows) > nasKERawMaxRows || total > nasKERawMaxBytes {
			return nil, errors.New("name-size survivor batch exceeds bounded rows or bytes")
		}
	}
	if sc.Err() != nil || len(rows) == 0 {
		return nil, errors.New("name-size survivor roster empty or unreadable")
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ClipID < rows[j].ClipID })
	return rows, nil
}

// The same permanent reservation and global drain as exact-SHA. Read only
// historical persisted ACK metadata (not a fresh hash or a claimed fresh scan).
func nasKERawNameSizeCheckRows(ctx context.Context, q r2RetireQuerier, rows []nasKERawNameSizeRow, bucket, endpoint string) ([]nasKERawNameSizeProofRow, error) {
	if bucket != "stoarama" {
		return nil, errors.New("name-size survivor bucket differs")
	}
	var drained bool
	if err := q.QueryRow(ctx, `SELECT r2_retirement_writes_blocked($1,$2)`, bucket, endpoint).Scan(&drained); err != nil || !drained {
		return nil, errors.New("name-size survivor requires the existing drained R2 writer fence")
	}
	raw, err := json.Marshal(rows)
	if err != nil {
		return nil, err
	}
	rs, err := q.Query(ctx, `SELECT x.clip_id,c.sha256,f.verified_at,f.server_received_at FROM jsonb_to_recordset($1::jsonb) AS x(
 clip_id bigint,recording_id bigint,stream_id bigint,relative_path text,local_date date,bucket text,object_key text,size_bytes bigint,etag text)
 JOIN recording_clips c ON c.id=x.clip_id JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id
 WHERE nas_ke_raw_name_size_valid(x.clip_id,x.recording_id,x.stream_id,x.relative_path,x.local_date,x.bucket,$2,x.object_key,x.size_bytes,c.sha256,x.etag)`+nasKERawConflictsSQL+` ORDER BY x.clip_id`, raw, endpoint)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	want := map[int64]nasKERawNameSizeRow{}
	for _, v := range rows {
		want[v.ClipID] = v
	}
	var out []nasKERawNameSizeProofRow
	for rs.Next() {
		var id int64
		var p nasKERawNameSizeProofRow
		if err = rs.Scan(&id, &p.CatalogSHA256Metadata, &p.HistoricalACKVerifiedAt, &p.HistoricalACKReceivedAt); err != nil {
			return nil, err
		}
		v, ok := want[id]
		if !ok || !nasKELowerHex(p.CatalogSHA256Metadata, 32) {
			return nil, errors.New("name-size survivor catalogue identity changed")
		}
		delete(want, id)
		p.nasKERawNameSizeRow = v
		out = append(out, p)
	}
	if rs.Err() != nil || len(want) != 0 || len(out) != len(rows) {
		return nil, errors.New("name-size survivor batch has unproven current catalogue, historical ACK, window, stitched cover or retirement identity")
	}
	return out, nil
}

// Exact HEAD only. It is not a full-byte verification and cannot become one
// by copying catalog metadata into a proof. Contradictory SHA metadata vetoes.
func nasKERawNameSizeProve(ctx context.Context, store *r2.Client, metadata []nasKERawNameSizeProofRow) ([]nasKERawNameSizeProofRow, error) {
	budget, cancel := context.WithTimeout(ctx, nasKERawProofBudget)
	defer cancel()
	group, gctx := errgroup.WithContext(budget)
	group.SetLimit(nasKESurvivorHeadWorkers)
	out := make([]nasKERawNameSizeProofRow, len(metadata))
	for i, p := range metadata {
		group.Go(func() error {
			c, done := context.WithTimeout(gctx, nasKESurvivorHeadTimeout)
			defer done()
			head, err := nasKERawHead(c, store, p.rawIdentity(p.CatalogSHA256Metadata))
			if err != nil {
				return err
			}
			p.HeadStatus = 200
			p.HeadSize = head.SizeBytes
			p.HeadETag = head.ETag
			out[i] = p
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if budget.Err() != nil {
		return nil, errors.New("name-size HEAD proof incomplete")
	}
	for _, v := range out {
		if v.HeadStatus != 200 {
			return nil, errors.New("name-size HEAD proof incomplete")
		}
	}
	return out, nil
}
func nasKERawNameSizeReserve(ctx context.Context, tx pgx.Tx, store *r2.Client, rows []nasKERawNameSizeRow, roster, k string, reviewed []nasKERawNameSizeProofRow) error {
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(7343226011187)`).Scan(&locked); err != nil || !locked {
		return errors.New("name-size survivor reservation busy")
	}
	m, err := nasKERawNameSizeCheckRows(ctx, tx, rows, store.Bucket(), store.EndpointSHA256())
	if err != nil {
		return err
	}
	proved, err := nasKERawNameSizeProve(ctx, store, m)
	if err != nil {
		return err
	}
	a, err := json.Marshal(reviewed)
	if err != nil {
		return err
	}
	b, err := json.Marshal(proved)
	if err != nil {
		return err
	}
	if !bytes.Equal(a, b) {
		return errors.New("name-size survivor proof changed under writer fence")
	}
	raw, err := json.Marshal(reviewed)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,etag,manifest_sha256,
 nas_ke_raw,nas_ke_name_size,nas_ke_recording_id,nas_ke_stream_id,nas_ke_relative_path,nas_ke_local_date,nas_ke_k_sha256)
 SELECT 'r2',x.bucket,$2,x.object_key,'raw',x.clip_id,x.size_bytes,c.sha256,x.etag,$3,
 true,true,x.recording_id,x.stream_id,x.relative_path,x.local_date,$4
 FROM jsonb_to_recordset($1::jsonb) AS x(clip_id bigint,recording_id bigint,stream_id bigint,relative_path text,local_date date,
 bucket text,object_key text,size_bytes bigint,etag text,catalog_sha256_metadata text,
 historical_ack_verified_at timestamptz,historical_ack_received_at timestamptz)
 JOIN recording_clips c ON c.id=x.clip_id AND c.sha256=x.catalog_sha256_metadata
 JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id
  AND f.verified_at=x.historical_ack_verified_at AND f.server_received_at=x.historical_ack_received_at`, raw, store.EndpointSHA256(), roster, k)
	if err != nil || tag.RowsAffected() != int64(len(rows)) {
		return errors.New("name-size survivor reservation batch refused")
	}
	return nil
}

func runNASKERawNameSizeSurvivors(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("nas-ke-survivors raw-name-size", flag.ExitOnError)
	file := fs.String("survivors", "", "reviewed name-size survivor JSONL; no SHA proof field")
	expected := fs.String("expected-sha256", "", "reviewed roster SHA256")
	kfile := fs.String("k", "", "reviewed K keys.tsv.gz")
	ksha := fs.String("expected-k-sha256", "", "reviewed K SHA256")
	proofSHA := fs.String("expected-proof-sha256", "", "required reviewed dry-run proof SHA256 for apply")
	apply := fs.Bool("apply", false, "permanently reserve only this separately reviewed batch")
	if fs.Parse(args) != nil || fs.NArg() != 0 || *file == "" || *expected == "" || *kfile == "" || *ksha == "" || (*apply && !nasKELowerHex(*proofSHA, 32)) || (!*apply && *proofSHA != "") {
		log.Fatal(nasKESurvivorsUsage)
	}
	f, err := os.Open(*file)
	if err != nil {
		log.Fatal("name-size survivor roster unavailable")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 8<<20))
	f.Close()
	if err != nil || len(raw) >= 8<<20 {
		log.Fatal("name-size survivor roster unreadable or oversized")
	}
	roster, err := nasRosterSHA(*expected, nasKESurvivorSHA(raw), "name-size survivors")
	if err != nil {
		log.Fatal(err)
	}
	rows, err := parseNASKERawNameSizeRows(bytes.NewReader(raw))
	if err != nil {
		log.Fatal(err)
	}
	identities := make([]nasKERawRow, len(rows))
	for i, v := range rows {
		identities[i] = v.rawIdentity("")
	}
	k, err := nasKERawCheckK(*kfile, *ksha, identities)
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
	m, err := nasKERawNameSizeCheckRows(ctx, pool, rows, store.Bucket(), store.EndpointSHA256())
	if err != nil {
		log.Fatal(err)
	}
	proved, err := nasKERawNameSizeProve(ctx, store, m)
	if err != nil {
		log.Fatal(err)
	}
	check, err := nasKERawNameSizeCheckRows(ctx, pool, rows, store.Bucket(), store.EndpointSHA256())
	if err != nil {
		log.Fatal(err)
	}
	a, err := json.Marshal(m)
	if err != nil {
		log.Fatal(err)
	}
	b, err := json.Marshal(check)
	if err != nil || !bytes.Equal(a, b) {
		log.Fatal("name-size catalogue or historical ACK changed during proof")
	}
	proof := nasKERawNameSizeProof{Identity: "name_size", SHA256Proven: false, RosterSHA256: roster, KSHA256: k, EndpointSHA256: store.EndpointSHA256(), Survivors: proved}
	p, err := json.Marshal(proof)
	if err != nil {
		log.Fatal("name-size survivor proof encoding failed")
	}
	digest := nasKESurvivorSHA(p)
	if *apply {
		if digest != *proofSHA {
			log.Fatal("name-size survivor proof differs from reviewed dry-run")
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			log.Fatal("name-size survivor reservation transaction unavailable")
		}
		defer tx.Rollback(ctx)
		if err = nasKERawNameSizeReserve(ctx, tx, store, rows, roster, k, proved); err != nil {
			log.Fatal(err)
		}
		if err = tx.Commit(ctx); err != nil {
			log.Fatal("name-size survivor reservation commit unconfirmed; inspect, do not retry blindly")
		}
	}
	if err = json.NewEncoder(os.Stdout).Encode(map[string]any{"dry_run": !*apply, "reserved": *apply, "delete_authority": false, "proof_sha256": digest, "proof": proof}); err != nil {
		log.Fatal(fmt.Errorf("name-size proof output failed: %w", err))
	}
}
