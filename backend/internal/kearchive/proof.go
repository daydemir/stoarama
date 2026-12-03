package kearchive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

// Reader is deliberately read-only: registration cannot write R2 objects,
// obtain capabilities, delete, or publish through this interface.
type Reader interface {
	Bucket() string
	EndpointSHA256() string
	HeadChecksumExact(context.Context, string, string) (r2.ChecksumHead, error)
	OpenExactStrict(context.Context, string, string, string, int64) (io.ReadCloser, error)
}
type proofObject struct {
	Bucket         string `json:"bucket"`
	Key            string `json:"key"`
	SizeBytes      int64  `json:"size_bytes"`
	SHA256         string `json:"sha256"`
	MD5ETag        string `json:"md5_etag"`
	ContentType    string `json:"content_type"`
	ChecksumSHA256 string `json:"checksum_sha256_b64"`
}
type proofClassifier struct {
	Entry                string `json:"entry"`
	SourceSHA256         string `json:"source_sha256"`
	WindowProducer       string `json:"window_producer"`
	WindowProducerSHA256 string `json:"window_producer_sha256"`
	Builder              string `json:"builder"`
	BuilderSHA256        string `json:"builder_sha256"`
}
type proofLineage struct {
	Ordinal           int    `json:"ordinal"`
	ClipID            int64  `json:"clip_id"`
	OriginalKey       string `json:"original_key"`
	OriginalSizeBytes int64  `json:"original_size_bytes"`
	OriginalSHA256    string `json:"original_sha256"`
	OriginalETag      string `json:"original_etag_md5"`
	PartKey           string `json:"part_key"`
	PartSHA256        string `json:"part_sha256"`
	StartUTC          string `json:"start_utc"`
	EndUTC            string `json:"end_utc"`
}
type proofSeam struct {
	PrevClipID  int64   `json:"prev_clip_id"`
	NextClipID  int64   `json:"next_clip_id"`
	Verdict     *string `json:"verdict"`
	NominalJoin bool    `json:"nominal_join"`
	Join        bool    `json:"join"`
	RefusedBy   *string `json:"refused_by"`
	DBGapUS     int64   `json:"db_gap_us"`
}
type proofDoc struct {
	Schema        string          `json:"schema"`
	UnitID        string          `json:"unit_id"`
	RecordingID   int64           `json:"recording_id"`
	StreamID      int64           `json:"stream_id"`
	Timezone      string          `json:"timezone"`
	LocalHour     string          `json:"local_hour"`
	JoinAuthority json.RawMessage `json:"join_authority"`
	Object        proofObject     `json:"object"`
	Release       string          `json:"release"`
	Tools         Tools           `json:"tools"`
	Classifier    proofClassifier `json:"classifier"`
	Lineage       []proofLineage  `json:"lineage"`
	Verdicts      []proofSeam     `json:"verdicts"`
	Verify        json.RawMessage `json:"verify"`
	NonActions    []string        `json:"explicit_non_actions"`
}

func validateProof(raw []byte, r Receipt, part Part, p Policy) error {
	if len(raw) == 0 || len(raw) > MaxProofBytes || int64(len(raw)) != part.Proof.SizeBytes || Digest(raw) != part.Proof.SHA256 {
		return errors.New("proof full GET size or SHA differs")
	}
	var d proofDoc
	if err := strictJSON(raw, &d); err != nil {
		return err
	}
	u := r.Unit
	wantObject := proofObject{Bucket, part.Object.Key, part.Object.SizeBytes, part.Object.SHA256, part.Object.ETag, "video/mp4", part.Object.ChecksumSHA256}
	wantClassifier := proofClassifier{"classifier85_reject_only_v2.decision via runner.classifier()", p.doc.ClassifierSHA,
		"cmd/e5win", r.Tools.E5winSHA256, "continuity_join concat, stream copy", p.doc.BuilderSHA}
	if d.Schema != "stoarama.ke-no-clock.proof.v2" || d.UnitID != u.UnitID || d.RecordingID != u.RecordingID || d.StreamID != u.StreamID ||
		d.Timezone != u.Timezone || d.LocalHour != u.LocalHour || d.Release != r.Release || d.Tools != r.Tools ||
		d.Object != wantObject || d.Classifier != wantClassifier || !verified(d.Verify) || !equalJSON(d.Verify, part.Verify) ||
		!slices.Equal(d.NonActions, p.doc.NonActions) {
		return errors.New("proof does not bind exact receipt, producer, object or verification")
	}
	var authority map[string]json.RawMessage
	if err := json.Unmarshal(p.doc.JoinAuthority, &authority); err != nil {
		return err
	}
	authority["instrument"] = r.Instrument
	wantAuthority, err := json.Marshal(authority)
	if err != nil {
		return err
	}
	if !equalJSON(d.JoinAuthority, wantAuthority) {
		return errors.New("proof archive-only authority or instrument differs")
	}
	by := map[int64]Clip{}
	for _, c := range u.Clips {
		by[c.ClipID] = c
	}
	if len(d.Lineage) != len(part.Members) {
		return errors.New("proof member count differs")
	}
	for j, id := range part.Members {
		c := by[id]
		want := proofLineage{j + 1, id, c.ObjectKey, c.SizeBytes, c.SHA256, c.ETag, part.Object.Key, part.Object.SHA256, c.StartUTC, c.EndUTC}
		if d.Lineage[j] != want {
			return errors.New("proof source identity, order or part membership differs")
		}
	}
	wantSeams := []proofSeam{}
	for _, s := range r.Seams {
		if slices.Contains(part.Members, s.PrevClipID) || slices.Contains(part.Members, s.NextClipID) {
			wantSeams = append(wantSeams, proofSeam{s.PrevClipID, s.NextClipID, s.Verdict, s.NominalJoin, s.Join, s.RefusedBy, s.DBGapUS})
		}
	}
	if !reflect.DeepEqual(d.Verdicts, wantSeams) {
		return errors.New("proof seam projection differs")
	}
	return nil
}

func exactHead(ctx context.Context, store Reader, o Object) (r2.ChecksumHead, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	h, err := store.HeadChecksumExact(ctx, o.Key, o.ETag)
	if err != nil {
		return h, fmt.Errorf("provider checksum HEAD failed for %s", o.Key)
	}
	if h.SizeBytes != o.SizeBytes || h.ETag != o.ETag || h.ChecksumSHA256 != o.ChecksumSHA256 ||
		h.SHA256Metadata != o.SHA256 || (h.ChecksumType != "" && h.ChecksumType != "FULL_OBJECT") {
		return h, fmt.Errorf("live provider checksum/size/ETag differs for %s", o.Key)
	}
	return h, nil
}

// VerifyR2 independently checks every live media/proof checksum HEAD against
// the stage full-GET receipt, and reads/hash-checks the exact proof bytes. No
// media download, PUT, or fallback to a metadata-only hash.
func VerifyR2(ctx context.Context, store Reader, v *ValidatedBundle, p Policy) error {
	if store.Bucket() != Bucket || v.Bundle.Bucket != Bucket || store.EndpointSHA256() != v.Bundle.EndpointSHA256 {
		return errors.New("archive bucket or endpoint differs from reviewed bundle")
	}
	for i := range v.Units {
		u := &v.Units[i]
		u.ProofBytes = nil
		for _, part := range u.Receipt.Parts {
			mh, err := exactHead(ctx, store, part.Object)
			if err != nil {
				return err
			}
			ph, err := exactHead(ctx, store, part.Proof)
			if err != nil {
				return err
			}
			proof, err := readProof(ctx, store, part.Proof, ph.VersionID)
			if err != nil {
				return err
			}
			if err := validateProof(proof, u.Receipt, part, p); err != nil {
				return fmt.Errorf("proof %s: %w", part.Proof.Key, err)
			}
			p2, err := exactHead(ctx, store, part.Proof)
			if err != nil {
				return err
			}
			m2, err := exactHead(ctx, store, part.Object)
			if err != nil {
				return err
			}
			if ph.VersionID != p2.VersionID || mh.VersionID != m2.VersionID {
				return errors.New("archive object generation changed during verification")
			}
			u.ProofBytes = append(u.ProofBytes, proof)
		}
	}
	return nil
}

func readProof(ctx context.Context, store Reader, o Object, version string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	body, err := store.OpenExactStrict(ctx, o.Key, o.ETag, version, o.SizeBytes)
	if err != nil {
		return nil, fmt.Errorf("conditional proof GET failed for %s", o.Key)
	}
	defer body.Close()
	raw, err := io.ReadAll(io.LimitReader(body, o.SizeBytes+1))
	if err != nil || int64(len(raw)) != o.SizeBytes || Digest(raw) != o.SHA256 {
		return nil, fmt.Errorf("conditional proof GET size/SHA differs for %s", o.Key)
	}
	return raw, nil
}
