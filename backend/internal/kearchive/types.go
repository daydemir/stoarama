package kearchive

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

type Clip struct {
	ClipID          int64   `json:"clip_id"`
	RecordingID     int64   `json:"recording_id"`
	CatalogIndex    int     `json:"catalog_index"`
	RecordingJobID  *int64  `json:"recording_job_id"`
	CaptureSequence *int64  `json:"capture_sequence"`
	Attempt         string  `json:"attempt"`
	Lease           string  `json:"lease"`
	ObjectKey       string  `json:"object_key"`
	ETag            string  `json:"etag"`
	SizeBytes       int64   `json:"size_bytes"`
	SHA256          string  `json:"sha256"`
	AudioPresent    bool    `json:"audio_present"`
	NominalS        float64 `json:"nominal_s"`
	StartUS         int64   `json:"start_us"`
	EndUS           int64   `json:"end_us"`
	StartUTC        string  `json:"start_utc"`
	EndUTC          string  `json:"end_utc"`
	Unpurged        bool    `json:"unpurged"`
	Retired         bool    `json:"retired"`
	Duplicate       bool    `json:"duplicate"`
}
type Unit struct {
	UnitID         string `json:"unit_id"`
	RecordingID    int64  `json:"recording_id"`
	StreamID       int64  `json:"stream_id"`
	Timezone       string `json:"timezone"`
	LocalHour      string `json:"local_hour"`
	Clips          []Clip `json:"clips"`
	CandidateSeams int    `json:"candidate_seams"`
	InputBytes     int64  `json:"input_bytes"`
}
type Tools struct {
	Platform          string `json:"platform"`
	Python            string `json:"python"`
	CPUModel          string `json:"cpu_model"`
	CPUFeaturesSHA256 string `json:"cpu_features_sha256"`
	FFmpegSHA256      string `json:"ffmpeg_sha256"`
	FFprobeSHA256     string `json:"ffprobe_sha256"`
	E5winSHA256       string `json:"e5win_sha256"`
	E5SHA256          string `json:"e5_sha256"`
	Instrument        string `json:"instrument"`
	FFmpegVersion     string `json:"ffmpeg_version"`
	Revision          string `json:"revision"`
	Worker            string `json:"worker,omitempty"`
	CPUs              int    `json:"cpus,omitempty"`
}

func (t Tools) fingerprint() map[string]string {
	return map[string]string{"platform": t.Platform, "python": t.Python, "cpu_model": t.CPUModel, "cpu_features_sha256": t.CPUFeaturesSHA256,
		"ffmpeg_sha256": t.FFmpegSHA256, "ffprobe_sha256": t.FFprobeSHA256, "e5win_sha256": t.E5winSHA256, "e5_sha256": t.E5SHA256}
}

type Seam struct {
	Index           int             `json:"idx"`
	PrevClipID      int64           `json:"prev_clip_id"`
	NextClipID      int64           `json:"next_clip_id"`
	DBGapUS         int64           `json:"db_gap_us"`
	Forced          *string         `json:"forced"`
	Join            bool            `json:"join"`
	NominalJoin     bool            `json:"nominal_join"`
	Verdict         *string         `json:"verdict"`
	RefusedBy       *string         `json:"refused_by"`
	MediaMatch      *bool           `json:"media_match,omitempty"`
	FrameMatch      json.RawMessage `json:"frame_match,omitempty"`
	Status          *string         `json:"status,omitempty"`
	BaselineK       *bool           `json:"baselineK,omitempty"`
	SourceIntegrity *string         `json:"source_integrity,omitempty"`
	Detail          json.RawMessage `json:"detail,omitempty"`
}
type Object struct {
	Key            string `json:"key"`
	SizeBytes      int64  `json:"size_bytes"`
	SHA256         string `json:"sha256"`
	ETag           string `json:"etag"`
	ChecksumSHA256 string `json:"checksum_sha256"`
	MetadataSHA256 string `json:"metadata_sha256"`
	Created        *bool  `json:"created"`
	VerifiedBy     string `json:"verified_by"`
}
type Part struct {
	Members   []int64         `json:"members"`
	Built     bool            `json:"built"`
	Verify    json.RawMessage `json:"verify"`
	Object    Object          `json:"object"`
	Proof     Object          `json:"proof"`
	RefusedBy string          `json:"refused_by,omitempty"`
}
type Receipt struct {
	Schema      string          `json:"schema"`
	Status      string          `json:"status"`
	Unit        Unit            `json:"unit"`
	Seams       []Seam          `json:"seams"`
	Parts       []Part          `json:"parts"`
	Singletons  []int64         `json:"singletons"`
	StagedBytes int64           `json:"staged_bytes"`
	Seconds     json.RawMessage `json:"seconds"`
	Release     string          `json:"release"`
	Tools       Tools           `json:"tools"`
	Instrument  json.RawMessage `json:"instrument"`
}
type IndexRow struct {
	UnitID       string  `json:"unit_id"`
	RecordingID  int64   `json:"recording_id"`
	Status       string  `json:"status"`
	ClipIDs      []int64 `json:"clip_ids"`
	InputBytes   int64   `json:"input_bytes"`
	StagedBytes  int64   `json:"staged_bytes"`
	Parts        int     `json:"parts"`
	RefusedParts int     `json:"refused_parts"`
	Singletons   int     `json:"singletons"`
	ReceiptPath  string  `json:"receipt,omitempty"`
}
type JournalRow struct {
	State     string          `json:"state"`
	UnitID    string          `json:"unit_id"`
	Key       string          `json:"key"`
	SHA256    string          `json:"sha256"`
	ClipIDs   []int64         `json:"clip_ids,omitempty"`
	SizeBytes int64           `json:"size_bytes,omitempty"`
	MD5ETag   string          `json:"md5_etag,omitempty"`
	Worker    string          `json:"worker,omitempty"`
	Failure   *string         `json:"failure,omitempty"`
	Readback  json.RawMessage `json:"readback,omitempty"`
}
type BundleUnit struct {
	Index         IndexRow     `json:"index"`
	ReceiptSHA256 string       `json:"receipt_sha256"`
	Receipt       []byte       `json:"receipt"`
	Journal       []JournalRow `json:"journal"`
}
type Bundle struct {
	Schema         string       `json:"schema"`
	RecordingID    int64        `json:"recording_id"`
	LocalDate      string       `json:"local_date"`
	Bucket         string       `json:"bucket"`
	EndpointSHA256 string       `json:"endpoint_sha256"`
	IndexSHA256    string       `json:"index_sha256"`
	JournalSHA256  string       `json:"journal_sha256"`
	Units          []BundleUnit `json:"units"`
}
type Counts struct {
	Units           int   `json:"units"`
	Parts           int   `json:"parts"`
	Sources         int   `json:"source_clips"`
	Covered         int   `json:"covered_clips"`
	MediaBytes      int64 `json:"media_bytes"`
	ProofBytes      int64 `json:"proof_bytes"`
	CoveredRawBytes int64 `json:"potential_raw_catalog_bytes_not_eligible"`
}
type VerifiedUnit struct {
	Evidence   BundleUnit
	Receipt    Receipt
	Instrument InstrumentRecord
	Counts     Counts
	ProofBytes [][]byte // populated only by fresh strict R2 verification
}
type ValidatedBundle struct {
	Bundle Bundle
	Raw    []byte
	SHA256 string
	Units  []VerifiedUnit
	Counts Counts
}

func (c *Counts) add(x Counts) {
	c.Units += x.Units
	c.Parts += x.Parts
	c.Sources += x.Sources
	c.Covered += x.Covered
	c.MediaBytes += x.MediaBytes
	c.ProofBytes += x.ProofBytes
	c.CoveredRawBytes += x.CoveredRawBytes
}
func (u Unit) IDs() []int64 {
	ids := make([]int64, len(u.Clips))
	for i, c := range u.Clips {
		ids[i] = c.ClipID
	}
	return ids
}

func ParseBundle(raw []byte, expected string, p Policy) (ValidatedBundle, error) {
	var v ValidatedBundle
	if len(raw) == 0 || len(raw) > MaxBundleBytes || !ValidSHA(expected) || Digest(raw) != expected {
		return v, errors.New("bundle is empty, oversized or differs from reviewed SHA-256")
	}
	if err := strictJSON(raw, &v.Bundle); err != nil {
		return v, err
	}
	b := v.Bundle
	if b.Schema != "stoarama.ke-archive.registration-bundle.v1" || !AllowedRecording(b.RecordingID) || b.Bucket != Bucket || !ValidSHA(b.EndpointSHA256) ||
		!ValidSHA(b.IndexSHA256) || !ValidSHA(b.JournalSHA256) || len(b.Units) == 0 || len(b.Units) > MaxUnits {
		return v, errors.New("invalid bounded archive bundle scope")
	}
	if d, err := time.Parse("2006-01-02", b.LocalDate); err != nil || d.Format("2006-01-02") != b.LocalDate {
		return v, errors.New("invalid bundle local date")
	}
	ids := map[int64]bool{}
	keys := map[string]bool{}
	units := map[string]bool{}
	for _, e := range b.Units {
		u, err := validateUnit(e, b.RecordingID, b.LocalDate, p)
		if err != nil {
			return v, fmt.Errorf("unit %s: %w", e.Index.UnitID, err)
		}
		if units[u.Receipt.Unit.UnitID] {
			return v, errors.New("duplicate unit")
		}
		units[u.Receipt.Unit.UnitID] = true
		for _, c := range u.Receipt.Unit.Clips {
			if ids[c.ClipID] {
				return v, errors.New("duplicate source across units")
			}
			ids[c.ClipID] = true
		}
		for _, part := range u.Receipt.Parts {
			for _, k := range []string{part.Object.Key, part.Proof.Key} {
				if keys[k] {
					return v, errors.New("duplicate archive key")
				}
				keys[k] = true
			}
		}
		v.Units = append(v.Units, u)
		if u.Counts.MediaBytes > math.MaxInt64-v.Counts.MediaBytes || u.Counts.ProofBytes > math.MaxInt64-v.Counts.ProofBytes ||
			u.Counts.CoveredRawBytes > math.MaxInt64-v.Counts.CoveredRawBytes {
			return v, errors.New("bundle byte count overflow")
		}
		v.Counts.add(u.Counts)
		if v.Counts.Sources > MaxSources || v.Counts.Parts > MaxParts || v.Counts.ProofBytes > MaxProofTotal {
			return v, errors.New("archive bundle exceeds bounded source/part/proof aggregate")
		}
	}
	v.Raw = bytes.Clone(raw)
	v.SHA256 = expected
	return v, nil
}

func validateUnit(e BundleUnit, recording int64, localDate string, p Policy) (VerifiedUnit, error) {
	v := VerifiedUnit{Evidence: e}
	if len(e.Receipt) == 0 || len(e.Receipt) > MaxReceiptBytes || !ValidSHA(e.ReceiptSHA256) || Digest(e.Receipt) != e.ReceiptSHA256 {
		return v, errors.New("receipt digest or size differs")
	}
	if err := strictJSON(e.Receipt, &v.Receipt); err != nil {
		return v, err
	}
	r := v.Receipt
	u := r.Unit
	if r.Schema != "stoarama.ke-archive.unit-receipt.v1" || r.Status != "staged" || len(r.Parts) == 0 || u.RecordingID != recording || u.StreamID <= 0 ||
		len(u.Clips) < 2 || u.CandidateSeams <= 0 || !unitRE.MatchString(u.UnitID) || p.DeniedUnit(u.UnitID) {
		return v, errors.New("only a settled, nonempty v2 staged unit is eligible")
	}
	loc, err := time.LoadLocation(u.Timezone)
	if err != nil {
		return v, errors.New("invalid unit timezone")
	}
	hour, err := time.Parse("2006-01-02T15-0700", u.LocalHour)
	if err != nil || !strings.HasPrefix(u.LocalHour, localDate+"T") ||
		hour.In(loc).Format("2006-01-02T15-0700") != u.LocalHour ||
		u.UnitID != fmt.Sprintf("%d-%s-%d", recording, u.LocalHour, u.Clips[0].ClipID) {
		return v, errors.New("unit hour, timezone or identity differs")
	}
	if v.Instrument, err = p.instrument(r.Release, r.Instrument, r.Tools); err != nil {
		return v, err
	}
	i := e.Index
	if i.ReceiptPath != "" || i.Status != "staged" || i.UnitID != u.UnitID || i.RecordingID != u.RecordingID || !slices.Equal(i.ClipIDs, u.IDs()) ||
		i.InputBytes != u.InputBytes || i.StagedBytes != r.StagedBytes || i.Parts != len(r.Parts) || i.RefusedParts != 0 || i.Singletons != len(r.Singletons) {
		return v, errors.New("indexed receipt identity differs")
	}
	by := map[int64]Clip{}
	inputBytes := int64(0)
	rawKeys := map[string]bool{}
	rawSHAs := map[string]bool{}
	for j, c := range u.Clips {
		if c.ClipID <= 0 || p.DeniedClip(c.ClipID) || by[c.ClipID].ClipID != 0 || c.RecordingID != recording || !c.Unpurged || c.Retired ||
			c.SizeBytes <= 0 || !ValidSHA(c.SHA256) || !safeKey(c.ObjectKey) || strings.HasPrefix(c.ObjectKey, "joined/") || c.ETag == "" ||
			len(c.ETag) > 128 || c.StartUS <= 0 || c.EndUS <= c.StartUS || c.CatalogIndex < 0 || math.IsNaN(c.NominalS) || math.IsInf(c.NominalS, 0) || c.NominalS <= 0 ||
			time.UnixMicro(c.StartUS).In(loc).Format("2006-01-02T15-0700") != u.LocalHour ||
			time.UnixMicro(c.StartUS).UTC().Format(time.RFC3339) != c.StartUTC || time.UnixMicro(c.EndUS).UTC().Format(time.RFC3339) != c.EndUTC {
			return v, fmt.Errorf("invalid, denied or changed source identity %d", c.ClipID)
		}
		if j > 0 {
			prev := u.Clips[j-1]
			if c.CatalogIndex <= prev.CatalogIndex || c.StartUS < prev.StartUS || (c.StartUS == prev.StartUS && c.ClipID <= prev.ClipID) {
				return v, errors.New("source order differs")
			}
		}
		if (rawKeys[c.ObjectKey] || rawSHAs[c.SHA256]) && !c.Duplicate {
			return v, errors.New("unmarked duplicate source identity")
		}
		rawKeys[c.ObjectKey] = true
		rawSHAs[c.SHA256] = true
		by[c.ClipID] = c
		if c.SizeBytes > math.MaxInt64-inputBytes {
			return v, errors.New("input bytes overflow")
		}
		inputBytes += c.SizeBytes
	}
	if inputBytes != u.InputBytes || len(r.Seams) != len(u.Clips)-1 {
		return v, errors.New("source bytes or seam partition differs")
	}
	groups := [][]int64{{u.Clips[0].ClipID}}
	candidates := 0
	for j, s := range r.Seams {
		a, b := u.Clips[j], u.Clips[j+1]
		if s.Index != j || s.PrevClipID != a.ClipID || s.NextClipID != b.ClipID || s.DBGapUS != b.StartUS-a.EndUS {
			return v, errors.New("seam endpoints or DB gap differ")
		}
		forced := metadataSplit(a, b)
		if forced == "" {
			candidates++
		}
		if a.Duplicate || b.Duplicate {
			forced = "duplicate_clip"
		}
		if (forced == "" && s.Forced != nil) || (forced != "" && (s.Forced == nil || *s.Forced != forced || s.Join || s.RefusedBy == nil || *s.RefusedBy != forced)) {
			return v, errors.New("seam forced split differs from pinned metadata gate")
		}
		if s.Join {
			if !s.NominalJoin || s.Verdict == nil || !slices.Contains([]string{"continuous", "jump", "low_motion"}, *s.Verdict) ||
				s.MediaMatch == nil || !*s.MediaMatch || s.RefusedBy != nil || forced != "" ||
				s.Status == nil || *s.Status != "RESEARCH_nomination" || s.SourceIntegrity == nil || *s.SourceIntegrity != "UNKNOWN_full_source_integrity" {
				return v, errors.New("joined seam violates pinned archive nomination/metadata gate")
			}
			groups[len(groups)-1] = append(groups[len(groups)-1], b.ClipID)
		} else {
			if s.RefusedBy == nil || *s.RefusedBy == "" {
				return v, errors.New("split seam lacks refusal")
			}
			groups = append(groups, []int64{b.ClipID})
		}
	}
	if candidates != u.CandidateSeams {
		return v, errors.New("candidate seam count differs")
	}
	partIdx := 0
	singles := []int64{}
	keys := map[string]bool{}
	v.Counts = Counts{Units: 1, Sources: len(u.Clips)}
	for _, g := range groups {
		if len(g) == 1 {
			singles = append(singles, g[0])
			continue
		}
		if partIdx >= len(r.Parts) {
			return v, errors.New("missing built part")
		}
		part := r.Parts[partIdx]
		partIdx++
		if !part.Built || part.RefusedBy != "" || !slices.Equal(part.Members, g) || !verified(part.Verify) {
			return v, errors.New("built part or verification does not match joined group")
		}
		if err := part.Object.validate(MediaKey(part.Object.SHA256), MaxPut, p); err != nil {
			return v, err
		}
		if err := part.Proof.validate(ProofKey(part.Object.SHA256), MaxProofBytes, p); err != nil {
			return v, err
		}
		if r.Tools.Worker == "" || part.Object.VerifiedBy != "droplet "+r.Tools.Worker+" streamed full GET + Jelly HEAD" ||
			part.Proof.VerifiedBy != "Jelly HEAD + streamed full GET" {
			return v, errors.New("receipt lacks exact completed stage read-back evidence")
		}
		for _, k := range []string{part.Object.Key, part.Proof.Key} {
			if keys[k] {
				return v, errors.New("duplicate part key")
			}
			keys[k] = true
		}
		v.Counts.Parts++
		v.Counts.Covered += len(g)
		v.Counts.MediaBytes += part.Object.SizeBytes
		v.Counts.ProofBytes += part.Proof.SizeBytes
		for _, id := range g {
			v.Counts.CoveredRawBytes += by[id].SizeBytes
		}
	}
	if partIdx != len(r.Parts) || !slices.Equal(singles, r.Singletons) || v.Counts.MediaBytes != r.StagedBytes || v.Counts.Covered == 0 {
		return v, errors.New("receipt does not partition sources into exact built parts and raw singletons")
	}
	if err := validateJournal(e.Journal, r, p); err != nil {
		return v, err
	}
	return v, nil
}

// Mirrors only the deterministic metadata pre-gate, never the measured E5 classifier.
func metadataSplit(a, b Clip) string {
	switch {
	case b.CatalogIndex != a.CatalogIndex+1:
		return "not_catalog_adjacent"
	case b.StartUS != a.EndUS:
		return "db_gap_nonzero"
	case a.RecordingJobID == nil || b.RecordingJobID == nil || *a.RecordingJobID <= 0 || *b.RecordingJobID <= 0 ||
		a.Lease == "" || b.Lease == "" || a.CaptureSequence == nil || b.CaptureSequence == nil:
		return "capture_identity_missing"
	case *a.RecordingJobID != *b.RecordingJobID || a.Attempt != b.Attempt || a.Lease != b.Lease:
		return "capture_identity_changed"
	case *b.CaptureSequence != *a.CaptureSequence+1:
		return "capture_sequence_gap"
	default:
		return ""
	}
}

func safeKey(key string) bool {
	return key != "" && len(key) <= 1024 && strings.TrimSpace(key) == key && !strings.ContainsAny(key, "?\r\n\x00") && !strings.Contains(key, "://")
}
func checksum(sha string) string {
	b, _ := hex.DecodeString(sha)
	return base64.StdEncoding.EncodeToString(b)
}
func (o Object) validate(key string, max int64, p Policy) error {
	if !ValidSHA(o.SHA256) || o.Key != key || p.DeniedKey(o.Key) || !md5RE.MatchString(o.ETag) || o.SizeBytes <= 0 || o.SizeBytes > max ||
		o.ChecksumSHA256 != checksum(o.SHA256) || o.MetadataSHA256 != o.SHA256 || o.Created == nil || o.VerifiedBy == "" {
		return errors.New("staged object/proof identity or permanent incident exclusion")
	}
	return nil
}
func verified(raw json.RawMessage) bool {
	var v struct {
		OK       bool     `json:"ok"`
		Problems []string `json:"problems"`
		Payload  bool     `json:"payload_chain_matches"`
		Timing   bool     `json:"timing_matches"`
		Decode   bool     `json:"full_decode_ok"`
	}
	return json.Unmarshal(raw, &v) == nil && v.OK && v.Problems != nil && len(v.Problems) == 0 && v.Payload && v.Timing && v.Decode
}
func validateJournal(rows []JournalRow, r Receipt, p Policy) error {
	parts := map[string]Part{}
	pending := map[string]bool{}
	done := map[string]bool{}
	for _, part := range r.Parts {
		parts[part.Object.Key] = part
	}
	for _, j := range rows {
		part, ok := parts[j.Key]
		if !ok || p.DeniedKey(j.Key) || j.UnitID != r.Unit.UnitID || j.SHA256 != part.Object.SHA256 {
			return errors.New("unmatched or denied journal key")
		}
		switch j.State {
		case "putting":
			if !slices.Equal(j.ClipIDs, part.Members) || (j.SizeBytes != 0 && j.SizeBytes != part.Object.SizeBytes) || (j.MD5ETag != "" && j.MD5ETag != part.Object.ETag) {
				return errors.New("journal member or identity mismatch")
			}
			pending[j.Key] = true
		case "staged":
			if (j.SizeBytes != 0 && j.SizeBytes != part.Object.SizeBytes) || (j.MD5ETag != "" && j.MD5ETag != part.Object.ETag) || (len(j.ClipIDs) > 0 && !slices.Equal(j.ClipIDs, part.Members)) {
				return errors.New("staged journal identity differs")
			}
			if !pending[j.Key] {
				return errors.New("staged journal row has no putting intent")
			}
			pending[j.Key] = false
			done[j.Key] = true
		default:
			return errors.New("unsettled journal state")
		}
	}
	for k := range parts {
		if !done[k] || pending[k] {
			return errors.New("part lacks settled journal evidence")
		}
	}
	return nil
}
