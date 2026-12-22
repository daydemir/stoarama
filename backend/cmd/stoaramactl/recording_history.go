package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5"
)

const historyReviewSHA = "2b0e3e9410723730dabfe577657c4b4da3811342a6ef215a1458f9150147c1a1"
const recordingHistoryUsage = "usage: stoaramactl recordings history --stream 195|186 or recordings link-history --request JSON --expected-sha256 SHA [--apply]"

type recordingHistoryRequest struct {
	SourceRecordingID    int64  `json:"source_recording_id"`
	SourceStreamID       int64  `json:"source_stream_id"`
	CanonicalRecordingID int64  `json:"canonical_recording_id"`
	CanonicalStreamID    int64  `json:"canonical_stream_id"`
	ReviewSHA            string `json:"review_sha256"`
	ApprovalReference    string `json:"approval_reference"`
}

type recordingHistoryLink struct {
	recordingHistoryRequest
	RequestSHA     string    `json:"request_sha256"`
	SourceFirst    time.Time `json:"source_first_at"`
	SourceLast     time.Time `json:"source_last_at"`
	CanonicalFirst time.Time `json:"canonical_first_at"`
	Installed      bool      `json:"installed"`
}

func decodeRecordingHistoryRequest(raw []byte, expected string) (recordingHistoryRequest, error) {
	var req recordingHistoryRequest
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != expected {
		return req, errors.New("reviewed request digest mismatch")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF ||
		req.SourceRecordingID != 330 || req.SourceStreamID != 186 || req.CanonicalRecordingID != 404 || req.CanonicalStreamID != 195 ||
		req.ReviewSHA != historyReviewSHA || strings.TrimSpace(req.ApprovalReference) == "" || len(req.ApprovalReference) > 500 {
		return recordingHistoryRequest{}, errors.New("only the reviewed #186/330 to #195/404 history link is supported")
	}
	return req, nil
}

func planRecordingHistoryLink(ctx context.Context, tx pgx.Tx, req recordingHistoryRequest, digest string, apply bool) (recordingHistoryLink, error) {
	link := recordingHistoryLink{recordingHistoryRequest: req, RequestSHA: digest}
	var prior *string
	var current bool
	err := tx.QueryRow(ctx, `SELECT
  (SELECT min(clip_start_at) FROM recording_clips WHERE recording_id=s.id),
  (SELECT max(clip_end_at) FROM recording_clips WHERE recording_id=s.id),
  (SELECT min(clip_start_at) FROM recording_clips WHERE recording_id=t.id),
  (SELECT request_sha256 FROM recording_history_links WHERE source_recording_id=s.id),
  EXISTS(SELECT 1 FROM verified_recording_history_links WHERE source_recording_id=s.id)
 FROM recordings s JOIN recordings t ON t.account_id=s.account_id
 WHERE s.account_id=47 AND s.id=330 AND s.stream_id=186 AND s.status IN ('paused','completed')
   AND t.id=404 AND t.stream_id=195 AND t.status <> 'canceled'`).
		Scan(&link.SourceFirst, &link.SourceLast, &link.CanonicalFirst, &prior, &current)
	seoul, zoneErr := time.LoadLocation("Asia/Seoul")
	if err != nil || zoneErr != nil || !link.SourceFirst.Before(link.SourceLast) || link.SourceLast.After(link.CanonicalFirst) ||
		link.SourceFirst.In(seoul).Format("2006-01-02") != "2026-07-02" || link.SourceLast.In(seoul).Format("2006-01-02") != "2026-07-02" {
		return recordingHistoryLink{}, errors.New("reviewed recording identity or disjoint July 2 historical interval unavailable")
	}
	if prior != nil {
		if *prior != digest || !current {
			return recordingHistoryLink{}, errors.New("different history request is already recorded")
		}
		link.Installed = true
	}
	if apply && !link.Installed {
		_, err = tx.Exec(ctx, `INSERT INTO recording_history_links (source_recording_id,source_stream_id,canonical_recording_id,
 canonical_stream_id,account_id,review_sha256,approval_reference,request_sha256,source_first_at,source_last_at,canonical_first_at)
 VALUES(330,186,404,195,47,$1,$2,$3,$4,$5,$6)`, req.ReviewSHA, req.ApprovalReference, digest, link.SourceFirst, link.SourceLast, link.CanonicalFirst)
		if err != nil {
			return recordingHistoryLink{}, err
		}
		link.Installed = true
	}
	return link, nil
}

type recordingHistoryMember struct {
	RecordingID    int64      `json:"recording_id"`
	SourceStreamID int64      `json:"source_stream_id"`
	Linked         bool       `json:"linked_older_history"`
	FirstAt        *time.Time `json:"catalog_first_at"`
	LastAt         *time.Time `json:"catalog_last_at"`
	CatalogClips   int64      `json:"catalog_clips"`
	CatalogBytes   int64      `json:"catalog_bytes"`
	PurgedClips    int64      `json:"purged_clips"`
	Best14Start    *string    `json:"best14_start"`
	Best14End      *string    `json:"best14_end"`
}

// Read-only account47 catalog history; do not resolve aliases in any worker,
// authorization, delivery, or cleanup query. Catalog presence is not custody.
func loadRecordingHistory(ctx context.Context, tx pgx.Tx, stream int64) ([]recordingHistoryMember, error) {
	rows, err := tx.Query(ctx, `SELECT r.id,r.stream_id,l.source_recording_id IS NOT NULL,
 c.first_at,c.last_at,c.clips,c.bytes,c.purged,b.first_day,b.last_day
 FROM recordings r LEFT JOIN verified_recording_history_links l ON l.source_recording_id=r.id AND l.canonical_stream_id=$1
 CROSS JOIN LATERAL (SELECT min(clip_start_at) first_at,max(clip_end_at) last_at,count(*) clips,
   coalesce(sum(size_bytes),0)::bigint bytes,count(*) FILTER(WHERE purged_at IS NOT NULL) purged
   FROM recording_clips WHERE recording_id=r.id) c
 CROSS JOIN LATERAL (SELECT min(local_date)::text first_day,max(local_date)::text last_day
   FROM nas_cleanup_best14_days WHERE load_id=nas_cleanup_best14_current() AND recording_id=r.id AND stream_id=r.stream_id) b
 WHERE r.account_id=47 AND r.status<>'canceled' AND (r.stream_id=$1 OR l.source_recording_id IS NOT NULL)
 ORDER BY c.first_at NULLS LAST,r.id`, stream)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	members := []recordingHistoryMember{}
	for rows.Next() {
		var m recordingHistoryMember
		if err := rows.Scan(&m.RecordingID, &m.SourceStreamID, &m.Linked, &m.FirstAt, &m.LastAt, &m.CatalogClips, &m.CatalogBytes, &m.PurgedClips, &m.Best14Start, &m.Best14End); err != nil {
			return nil, err
		}
		members = append(members, m)
	}
	return members, rows.Err()
}

func runRecordingHistory(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("recordings "+args[0], flag.ExitOnError)
	if args[0] == "history" {
		stream := fs.Int64("stream", 0, "reviewed source or canonical stream")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || (*stream != 186 && *stream != 195) {
			log.Fatal(recordingHistoryUsage)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, true)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			log.Fatal("history transaction unavailable")
		}
		defer tx.Rollback(ctx)
		members, err := loadRecordingHistory(ctx, tx, *stream)
		if err != nil {
			log.Fatal("recording history unavailable")
		}
		if err := json.NewEncoder(os.Stdout).Encode(members); err != nil {
			log.Fatal(err)
		}
		return
	}
	request := fs.String("request", "", "reviewed exact history link JSON")
	expected := fs.String("expected-sha256", "", "reviewed request digest")
	apply := fs.Bool("apply", false, "append the link (separate reviewed GO); default read-only")
	if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *request == "" || *expected == "" {
		log.Fatal(recordingHistoryUsage)
	}
	raw, err := os.ReadFile(*request)
	if err != nil {
		log.Fatal("reviewed history request unavailable")
	}
	req, err := decodeRecordingHistoryRequest(raw, *expected)
	if err != nil {
		log.Fatal(err)
	}
	pool, err := r2RetireOpenPool(ctx, cfg, !*apply)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	opt := pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly}
	if *apply {
		opt.AccessMode = pgx.ReadWrite
	}
	tx, err := pool.BeginTx(ctx, opt)
	if err != nil {
		log.Fatal("recording history transaction unavailable")
	}
	defer tx.Rollback(ctx)
	link, err := planRecordingHistoryLink(ctx, tx, req, *expected, *apply)
	if err != nil {
		log.Fatal(err)
	}
	if *apply {
		if err := tx.Commit(ctx); err != nil {
			log.Fatal("recording history commit failed")
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(link); err != nil {
		log.Fatal(err)
	}
}
