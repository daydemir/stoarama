package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/collation"
	"github.com/jackc/pgx/v5"
)

const (
	nasStitchExactRevision   = "v85r-exact-1"
	nasStitchExactHeader     = "X-Stoarama-Native-Keep20"
	nasStitchExactCapability = "exact-v1"
	// Scope installation is deliberately small; every subsequent cohort is
	// independently reviewed against a fresh catalogue/ACK snapshot.
	NASKeep20NativeMaxSlots = 24
)

type nasStitchScopeClass string

const nasStitchKeep20Exact nasStitchScopeClass = "keep20_exact"

type nasStitchExactBinding struct {
	HourAt       time.Time  `json:"hour_at"`
	LocalDate    string     `json:"local_date"`
	DeliveryHour int        `json:"delivery_hour"`
	Timezone     string     `json:"timezone"`
	ScopeEnd     *time.Time `json:"scope_end,omitempty"`
}

type NASKeep20NativeSource struct {
	ClipID              int64     `json:"clip_id"`
	Bucket              string    `json:"bucket"`
	ObjectKey           string    `json:"object_key"`
	RelativePath        string    `json:"relative_path"`
	SizeBytes           int64     `json:"size_bytes"`
	SHA256              string    `json:"sha256"`
	StartAt             time.Time `json:"start_at"`
	EndAt               time.Time `json:"end_at"`
	InventoryVerifiedAt time.Time `json:"inventory_verified_at"`
}

type NASKeep20NativeSlot struct {
	RecordingID int64 `json:"recording_id"`
	StreamID    int64 `json:"stream_id"`
	nasStitchExactBinding
	Sources []NASKeep20NativeSource `json:"sources"`
}

type NASKeep20NativeManifest struct {
	Version     int                   `json:"version"`
	AuditSHA256 string                `json:"audit_sha256"`
	Slots       []NASKeep20NativeSlot `json:"slots"`
}

type nativeKeep20SlotEnvelope struct {
	CohortSHA string `json:"cohort_sha256"`
	NASKeep20NativeSlot
}

type NASKeep20NativeAdmission struct {
	ManifestSHA string `json:"manifest_sha256"`
	Slots       int    `json:"slots"`
	Sources     int    `json:"sources"`
	Bytes       int64  `json:"bytes"`
	DryRun      bool   `json:"dry_run"`
}

func DecodeNASKeep20NativeManifest(raw []byte, expected string) (NASKeep20NativeManifest, error) {
	var m NASKeep20NativeManifest
	if len(raw) == 0 || len(raw) > 32<<20 || !stitchSHA(expected) || cleanupSHA(raw) != expected {
		return m, errors.New("exact reviewed bounded native manifest SHA-256 required")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&m); err != nil || decoder.Decode(new(any)) != io.EOF {
		return m, errors.New("invalid native manifest")
	}
	// Canonical JSON avoids duplicate or differently interpreted field names
	// and makes the independently reviewed bytes the only admissible input.
	canonical, err := json.Marshal(m)
	if err != nil || !bytes.Equal(raw, canonical) {
		return m, errors.New("native manifest must be canonical JSON")
	}
	if m.Version != 1 || !stitchSHA(m.AuditSHA256) || len(m.Slots) < 1 || len(m.Slots) > NASKeep20NativeMaxSlots {
		return m, errors.New("bounded audited native manifest required")
	}
	return m, nil
}

func nativeExactSlotBounds(s NASKeep20NativeSlot) (time.Time, error) {
	if s.ScopeEnd != nil || s.RecordingID <= 0 || s.StreamID <= 0 || s.HourAt.IsZero() || !s.HourAt.UTC().Equal(s.HourAt.Truncate(time.Hour)) ||
		s.DeliveryHour < 1 || s.DeliveryHour > 12 || len(s.Sources) < 1 || len(s.Sources) > nasStitchMaxClips {
		return time.Time{}, errors.New("invalid native hour bounds")
	}
	loc, err := time.LoadLocation(s.Timezone)
	if err != nil {
		return time.Time{}, errors.New("invalid native slot timezone")
	}
	local := s.HourAt.In(loc)
	_, offset := local.Zone()
	_, endOffset := s.HourAt.Add(time.Hour).In(loc).Zone()
	if offset%3600 != 0 || offset != endOffset || local.Format(time.DateOnly) != s.LocalDate || local.Hour() != 7+s.DeliveryHour {
		return time.Time{}, errors.New("native slot does not match whole-hour local delivery slot")
	}
	end := s.HourAt.Add(time.Hour)
	var total int64
	seen := map[int64]bool{}
	for i, c := range s.Sources {
		if c.ClipID <= 0 || seen[c.ClipID] || c.Bucket != "stoarama" || !strings.HasPrefix(c.ObjectKey, "managed/") ||
			!validCleanupPath(c.RelativePath) || c.SizeBytes <= 0 || c.SizeBytes > nasStitchMaxBytes-total || !stitchSHA(c.SHA256) ||
			c.StartAt.Before(s.HourAt) || !c.StartAt.Before(s.HourAt.Add(time.Hour)) || !c.EndAt.After(c.StartAt) || c.InventoryVerifiedAt.IsZero() ||
			(i > 0 && (c.StartAt.Before(s.Sources[i-1].StartAt) || (c.StartAt.Equal(s.Sources[i-1].StartAt) && c.ClipID <= s.Sources[i-1].ClipID))) {
			return time.Time{}, errors.New("invalid, unordered, duplicate or oversized native source")
		}
		seen[c.ClipID] = true
		total += c.SizeBytes
		if c.EndAt.After(end) {
			end = c.EndAt
		}
	}
	return end, nil
}

func nativeExactSourceMatches(c nasCleanupItem, n NASKeep20NativeSource, s NASKeep20NativeSlot) bool {
	return c.SourceID == n.ClipID && c.StreamID == s.StreamID && c.RecordingID == s.RecordingID &&
		c.Bucket == n.Bucket && c.ObjectKey == n.ObjectKey && c.RelativePath == n.RelativePath &&
		c.SizeBytes == n.SizeBytes && c.SHA256 == n.SHA256 && c.StartAt.Equal(n.StartAt) && c.EndAt.Equal(n.EndAt) &&
		c.Timezone == s.Timezone && c.SidecarRequired
}

// Prepare the same exact split-only plan for dry-run and install. No raw
// restore, repair selection, inferred source, or broad scope is possible.
func buildNativeExactPlan(ctx context.Context, tx pgx.Tx, s NASKeep20NativeSlot, manifestSHA string) (nasStitchPlan, time.Time, error) {
	var p nasStitchPlan
	end, err := nativeExactSlotBounds(s)
	if err != nil {
		return p, time.Time{}, err
	}
	folders, err := cleanupFolderStreams()
	if err != nil {
		return p, time.Time{}, err
	}
	var live, conflict bool
	err = tx.QueryRow(ctx, `SELECT nas_media_keep20_scope($1,$2,$3)
 AND EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows WHERE stream_id=$1 AND timezone=$4 AND NOT keep_everything)
 AND EXISTS(SELECT 1 FROM nas_media_keep20_epoch WHERE connection_id=13)
 AND NOT nas_cleanup_best14_day($1,$6::date),
 EXISTS(SELECT 1 FROM nas_stitch_tasks WHERE recording_id=$5 AND hour_at=$2)
 OR EXISTS(SELECT 1 FROM nas_stitch_r2_hours WHERE recording_id=$5 AND hour_at=$2)
 OR EXISTS(SELECT 1 FROM nas_cleanup_frozen_streams WHERE stream_id=$1)
 OR EXISTS(SELECT 1 FROM recording_clips c WHERE c.recording_id=$5 AND c.clip_start_at<$2 AND c.clip_end_at>$2)
 OR EXISTS(SELECT 1 FROM nas_stitch_scopes WHERE class='ordinary' AND stream_id=$1 AND NOT paused
  AND approved_until>statement_timestamp() AND start_at<$3 AND end_at>$2)`, s.StreamID, s.HourAt, end, s.Timezone, s.RecordingID, s.LocalDate).Scan(&live, &conflict)
	if err != nil || !live || conflict {
		return p, time.Time{}, errors.New("native slot outside live non-KE pad or existing writer/scope/task conflict")
	}
	rows, err := tx.Query(ctx, `SELECT id FROM recording_clips WHERE recording_id=$1 AND clip_start_at>=$2 AND clip_start_at<$2+interval '1 hour'
 ORDER BY clip_start_at,id LIMIT 201`, s.RecordingID, s.HourAt)
	if err != nil {
		return p, time.Time{}, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil || len(ids) != len(s.Sources) {
		return p, time.Time{}, errors.New("native slot source membership differs from audit")
	}
	for i, n := range s.Sources {
		if ids[i] != n.ClipID {
			return p, time.Time{}, errors.New("native slot source order differs from audit")
		}
		c, err := readCleanupCatalogItem(ctx, tx, "raw", n.ClipID, n.Bucket, false)
		if err != nil || !nativeExactSourceMatches(c, n, s) || folders[cleanupFolderKey(c.RelativePath)] != s.StreamID {
			return p, time.Time{}, fmt.Errorf("native source catalogue/folder identity differs (clip %d)", n.ClipID)
		}
		var allowed bool
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_inventory_files f WHERE f.connection_id=13 AND f.clip_id=$1
 AND f.recording_id=$2 AND f.state='present' AND f.relative_path=$3 AND f.size_bytes=$4 AND f.sha256=$5
 AND f.verified_at=$6 AND f.verified_at BETWEEN statement_timestamp()-interval '24 hours' AND statement_timestamp()
 AND f.server_received_at BETWEEN statement_timestamp()-interval '24 hours' AND statement_timestamp()
 AND f.sidecar_relative_path=$3||'.stoarama.json' AND f.sidecar_size_bytes>0 AND f.sidecar_sha256 ~ '^[a-f0-9]{64}$'
 AND NOT nas_cleanup_day_receipted_absent(13,$3,$4,f.verified_at))
 AND NOT EXISTS(SELECT 1 FROM recording_clips WHERE display_path=$3 AND id<>$1)
 AND NOT nas_cleanup_file_reserved('raw',$1)
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_units WHERE relative_dir=regexp_replace($3,'/[^/]+$','') AND local_date=$7::date
  AND (state IN ('pending','permitted') OR attempt>0))
 AND NOT EXISTS(SELECT 1 FROM r2_retirement_reservations WHERE (kind='raw' AND source_id=$1) OR (bucket=$8 AND object_key=$9))
 AND NOT EXISTS(SELECT 1 FROM nas_keep20_native_sources WHERE clip_id=$1 OR relative_path=$3)`,
			n.ClipID, s.RecordingID, n.RelativePath, n.SizeBytes, n.SHA256, n.InventoryVerifiedAt, s.LocalDate, n.Bucket, n.ObjectKey).Scan(&allowed)
		if err != nil || !allowed {
			return p, time.Time{}, fmt.Errorf("native source has missing/stale ACK or cleanup/retirement conflict (clip %d)", n.ClipID)
		}
		p.Clips = append(p.Clips, c)
		p.Eligible = append(p.Eligible, true)
	}
	p.Policy, p.Revision, p.CorpusSHA = nasStitchPolicy, nasStitchExactRevision, nasStitchCorpusSHA
	p.KeepSHA, p.ManifestSHA, p.Class = manifestSHA, manifestSHA, nasStitchKeep20Exact
	binding := s.nasStitchExactBinding
	binding.ScopeEnd = &end
	p.StreamID, p.RecordingID, p.Exact = s.StreamID, s.RecordingID, &binding
	p.Joins = make([]bool, len(p.Clips)-1)
	p.Frozen = make([]json.RawMessage, len(p.Joins))
	p.OutputFolder = strings.Split(p.Clips[0].RelativePath, "/")[0] + "_V85r_keep28/" + fmt.Sprint(s.RecordingID) + "/" + s.HourAt.UTC().Format("2006-01-02T15-04-05Z")
	return p, end, nil
}

// Install only complete reviewed slots. Call in a read-only transaction for a
// dry-run; apply requires READ COMMITTED and a separately approved exact SHA.
func InstallNASKeep20NativeExact(ctx context.Context, tx pgx.Tx, m NASKeep20NativeManifest, expected string, reason string, until time.Time, apply bool) (NASKeep20NativeAdmission, error) {
	r := NASKeep20NativeAdmission{ManifestSHA: expected, DryRun: !apply}
	raw, marshalErr := json.Marshal(m)
	if marshalErr != nil || cleanupSHA(raw) != expected {
		return r, errors.New("native scope manifest bytes differ from reviewed SHA")
	}
	if !stitchSHA(expected) || m.Version != 1 || !stitchSHA(m.AuditSHA256) || len(m.Slots) < 1 || len(m.Slots) > NASKeep20NativeMaxSlots ||
		len(reason) < 1 || len(reason) > 500 || !until.After(time.Now()) || until.After(time.Now().Add(180*24*time.Hour)) {
		return r, errors.New("exact bounded reviewed native manifest and approval expiry required")
	}
	if apply {
		// Single native lane admission fence. Old scopes/tasks stay intact;
		// a busy cleanup or R2 protection gate will refuse before installation.
		var acquired bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, nasStitchFence).Scan(&acquired); err != nil || !acquired {
			return r, errors.New("native exact stitch admission gate busy")
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('stoarama.native_keep20_exact_admission','v1',true)`); err != nil {
			return r, err
		}
	}
	seenSlots := map[string]bool{}
	seenSources := map[int64]bool{}
	for _, s := range m.Slots {
		key := fmt.Sprintf("%d/%s", s.RecordingID, s.HourAt.UTC().Format(time.RFC3339Nano))
		if seenSlots[key] {
			return r, errors.New("duplicate native slot")
		}
		seenSlots[key] = true
		for _, n := range s.Sources {
			if seenSources[n.ClipID] {
				return r, errors.New("duplicate native cohort source")
			}
			seenSources[n.ClipID] = true
		}
		body, err := json.Marshal(nativeKeep20SlotEnvelope{CohortSHA: expected, NASKeep20NativeSlot: s})
		if err != nil {
			return r, err
		}
		sha := cleanupSHA(body)
		p, end, err := buildNativeExactPlan(ctx, tx, s, sha)
		if err != nil {
			return r, err
		}
		if apply {
			if _, err = tx.Exec(ctx, `INSERT INTO nas_keep20_native_slots(manifest_sha256,manifest,cohort_sha256,recording_id,stream_id,local_date,delivery_hour,hour_at,timezone)
 VALUES($1,$2,$3,$4,$5,$6::date,$7,$8,$9)`, sha, body, expected, s.RecordingID, s.StreamID, s.LocalDate, s.DeliveryHour, s.HourAt, s.Timezone); err != nil {
				return r, err
			}
			// Insert source protections before any task exists. The DB guard
			// serializes with all existing retirement gates and revalidates ACK.
			_, err = tx.CopyFrom(ctx, pgx.Identifier{"nas_keep20_native_sources"},
				[]string{"clip_id", "manifest_sha256", "bucket", "object_key", "relative_path", "size_bytes", "sha256", "start_at", "end_at", "inventory_verified_at"},
				pgx.CopyFromSlice(len(s.Sources), func(i int) ([]any, error) {
					n := s.Sources[i]
					return []any{n.ClipID, sha, n.Bucket, n.ObjectKey, n.RelativePath, n.SizeBytes, n.SHA256, n.StartAt, n.EndAt, n.InventoryVerifiedAt}, nil
				}))
			if err != nil {
				return r, err
			}
			var scope int64
			if err = tx.QueryRow(ctx, `INSERT INTO nas_stitch_scopes(stream_id,start_at,end_at,reason,approved_until,class,manifest_sha256)
 VALUES($1,$2,$3,$4,$5,'keep20_exact',$6) RETURNING id`, s.StreamID, s.HourAt, end, reason, until, sha).Scan(&scope); err != nil {
				return r, err
			}
			raw, err := json.Marshal(p)
			if err != nil {
				return r, err
			}
			if _, err = tx.Exec(ctx, `INSERT INTO nas_stitch_tasks(scope_id,recording_id,hour_at,plan,plan_sha256)
 VALUES($1,$2,$3,$4::jsonb,$5)`, scope, s.RecordingID, s.HourAt, string(raw), cleanupSHA(raw)); err != nil {
				return r, err
			}
		}
		r.Slots++
		r.Sources += len(s.Sources)
		for _, n := range s.Sources {
			r.Bytes += n.SizeBytes
		}
	}
	return r, nil
}

// An original is not a collated output. It attests the unchanged physical
// source and the strict native packet/frame decode, with no remux or join.
type nasStitchOriginal struct {
	Input           nasStitchInputProof `json:"input"`
	RelativePath    string              `json:"relative_path"`
	ReadbackSHA     string              `json:"readback_sha256"`
	Provenance      nasStitchProvenance `json:"provenance"`
	FullDecode      bool                `json:"full_decode"`
	NoAudio         bool                `json:"original_sources_no_audio"`
	MediaDurationUS int64               `json:"media_duration_us"`
}

type nativeExactPhysical struct {
	Identity [5]int64 `json:"identity"`
	Sidecar  struct {
		Identity [5]int64 `json:"identity"`
		SHA      string   `json:"sha256"`
	} `json:"sidecar"`
}

func validateNativeExactResult(p nasStitchPlan, q nasStitchResult) error {
	if p.Class != nasStitchKeep20Exact || q.Class != p.Class || p.Policy != nasStitchPolicy || q.Policy != p.Policy ||
		p.Revision != nasStitchExactRevision || p.Exact == nil || !stitchSHA(p.ManifestSHA) || p.KeepSHA != p.ManifestSHA ||
		q.ReceiptFolder != p.OutputFolder || !validCleanupPath(q.ReceiptFolder) || len(q.Outputs) != 0 || len(q.Repairs) != 0 ||
		len(p.Clips) < 1 || len(p.Clips) > nasStitchMaxClips || len(p.Eligible) != len(p.Clips) || len(p.Joins) != len(p.Clips)-1 ||
		len(p.Frozen) != len(p.Joins) || len(q.Seams) != len(p.Joins) || len(q.Originals)+len(q.LeftOut) != len(p.Clips) || len(q.Error) > 1000 ||
		(q.Error != "" && len(q.Originals) != 0) {
		return errors.New("incomplete split-only native original disposition")
	}
	for n, d := range q.Seams {
		if p.Joins[n] || !p.Eligible[n] || d.Policy != nasStitchPolicy || d.LeftID != p.Clips[n].SourceID || d.RightID != p.Clips[n+1].SourceID ||
			d.Join || d.Nomination || d.Frozen || d.DiagnosticSHA != "" || d.Decision != "hold" || len(d.Reason) > 200 ||
			(!(d.Status == "HELD_plan_join_unmeasured" && d.Reason == "no_approved_join_bound") &&
				!(q.Error != "" && d.Status == "HELD_task_data" && d.Reason != "")) {
			return errors.New("native exact seam is not an unmeasured, unapproved join")
		}
	}
	positions := map[int64]int{}
	for i, c := range p.Clips {
		if !p.Eligible[i] || c.SourceID <= 0 || c.Kind != "raw" || !c.SidecarRequired {
			return errors.New("invalid native original plan")
		}
		if _, ok := positions[c.SourceID]; ok {
			return errors.New("duplicate native original plan source")
		}
		positions[c.SourceID] = i
	}
	seen := map[int64]bool{}
	prev := -1
	for _, o := range q.Originals {
		proof := o.Input
		i, ok := positions[proof.ID]
		if !ok || seen[proof.ID] || i <= prev || !proof.RetirementHeld || proof.Repaired || proof.Packets <= 0 ||
			proof.Frames != proof.Packets || !stitchSHA(proof.PacketSHA) || !o.FullDecode || !o.NoAudio ||
			!validNASStitchProvenance(o.Provenance, nasStitchOnNAS) {
			return errors.New("invalid strict native original proof")
		}
		c := p.Clips[i]
		// Use the existing two-frame content-span tolerance, conservatively
		// measuring the average interval of the verified decoded packet/frame
		// census. A valid but truncated original must not count as a full leaf.
		stamped := float64(c.EndAt.Sub(c.StartAt)) / float64(time.Microsecond)
		if o.MediaDurationUS <= 0 || stamped <= 0 || math.Abs(float64(o.MediaDurationUS)-stamped) >
			collation.DefaultSeamPolicy().SpanFrameSlack*float64(o.MediaDurationUS)/float64(proof.Packets)+1 {
			return errors.New("native original decoded content span differs from catalogue")
		}
		var physical nativeExactPhysical
		if proof.SHA != c.SHA256 || proof.Size != c.SizeBytes || o.RelativePath != c.RelativePath ||
			o.ReadbackSHA != c.SHA256 || json.Unmarshal(proof.RawProof, &physical) != nil ||
			physical.Identity[0] != c.SizeBytes || physical.Identity[1] <= 0 || physical.Identity[2] <= 0 || physical.Identity[3] <= 0 ||
			physical.Sidecar.Identity[0] <= 0 || physical.Sidecar.Identity[1] <= 0 || physical.Sidecar.Identity[2] <= 0 ||
			physical.Sidecar.Identity[3] <= 0 || physical.Sidecar.Identity[3] == physical.Identity[3] ||
			physical.Sidecar.Identity[4] != physical.Identity[4] || !stitchSHA(physical.Sidecar.SHA) {
			return errors.New("native original physical identity differs")
		}
		c.Frozen, c.FrozenSidecar = physical.Identity, physical.Sidecar.Identity
		if !validCleanupProof(proof.RawProof, c) {
			return errors.New("native original raw/sidecar proof differs")
		}
		seen[proof.ID] = true
		prev = i
	}
	for _, id := range q.LeftOut {
		if _, ok := positions[id]; !ok || seen[id] {
			return errors.New("invalid native original hold disposition")
		}
		seen[id] = true
	}
	return nil
}

func nativeExactOriginalsCurrent(ctx context.Context, tx pgx.Tx, p nasStitchPlan, originals []nasStitchOriginal) error {
	for _, o := range originals {
		var physical nativeExactPhysical
		if err := json.Unmarshal(o.Input.RawProof, &physical); err != nil {
			return err
		}
		var current bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_keep20_native_sources n
 JOIN recording_clips c ON c.id=n.clip_id
 JOIN recordings r ON r.id=c.recording_id
 JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id
 WHERE n.clip_id=$1 AND n.manifest_sha256=$2 AND n.relative_path=$3 AND n.size_bytes=$4 AND n.sha256=$5
 AND c.recording_id=$6 AND r.stream_id=$7 AND r.account_id=47
 AND c.display_path=n.relative_path AND c.bucket=n.bucket AND c.object_key=n.object_key
 AND c.size_bytes=n.size_bytes AND c.sha256=n.sha256 AND c.clip_start_at=n.start_at AND c.clip_end_at=n.end_at
 AND f.recording_id=c.recording_id AND f.relative_path=n.relative_path AND f.size_bytes=n.size_bytes AND f.sha256=n.sha256
 AND f.state='present' AND f.verified_at>=n.inventory_verified_at AND f.sidecar_relative_path=n.relative_path||'.stoarama.json'
 AND f.sidecar_size_bytes=$8 AND f.sidecar_sha256=$9
 AND NOT nas_cleanup_day_receipted_absent(13,n.relative_path,n.size_bytes,f.verified_at)
 AND NOT EXISTS(SELECT 1 FROM recording_clips a WHERE a.display_path=n.relative_path AND a.id<>n.clip_id))`,
			o.Input.ID, p.ManifestSHA, o.RelativePath, o.Input.Size, o.Input.SHA, p.RecordingID, p.StreamID,
			physical.Sidecar.Identity[0], physical.Sidecar.SHA).Scan(&current)
		if err != nil || !current {
			return errors.New("native original current protected ACK differs")
		}
	}
	return nil
}

// Selection contains only the independently chosen audited slot and leaf IDs.
// The read-only planner materializes exact current catalogue and standard ACK
// identities; it cannot select a broader time range or silently drop a leaf.
type NASKeep20NativeSelectionSlot struct {
	RecordingID  int64   `json:"recording_id"`
	StreamID     int64   `json:"stream_id"`
	LocalDate    string  `json:"local_date"`
	DeliveryHour int     `json:"delivery_hour"`
	SourceIDs    []int64 `json:"source_ids"`
}
type NASKeep20NativeSelection struct {
	Version     int                            `json:"version"`
	AuditSHA256 string                         `json:"audit_sha256"`
	Slots       []NASKeep20NativeSelectionSlot `json:"slots"`
}

func DecodeNASKeep20NativeSelection(raw []byte, expected string) (NASKeep20NativeSelection, error) {
	var q NASKeep20NativeSelection
	if len(raw) == 0 || len(raw) > 32<<20 || !stitchSHA(expected) || cleanupSHA(raw) != expected {
		return q, errors.New("exact reviewed native selection SHA required")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&q); err != nil || d.Decode(new(any)) != io.EOF {
		return q, errors.New("invalid native selection")
	}
	canonical, err := json.Marshal(q)
	if err != nil || !bytes.Equal(raw, canonical) || q.Version != 1 || !stitchSHA(q.AuditSHA256) || len(q.Slots) < 1 || len(q.Slots) > NASKeep20NativeMaxSlots {
		return q, errors.New("bounded canonical audited native selection required")
	}
	return q, nil
}

func PlanNASKeep20NativeExact(ctx context.Context, tx pgx.Tx, q NASKeep20NativeSelection) (NASKeep20NativeManifest, error) {
	m := NASKeep20NativeManifest{Version: 1, AuditSHA256: q.AuditSHA256}
	if q.Version != 1 || !stitchSHA(q.AuditSHA256) || len(q.Slots) < 1 || len(q.Slots) > NASKeep20NativeMaxSlots {
		return m, errors.New("bounded audited native selection required")
	}
	seen := map[int64]bool{}
	for _, sel := range q.Slots {
		if sel.RecordingID <= 0 || sel.StreamID <= 0 || sel.DeliveryHour < 1 || sel.DeliveryHour > 12 || len(sel.SourceIDs) < 1 || len(sel.SourceIDs) > nasStitchMaxClips {
			return m, errors.New("invalid exact audited slot")
		}
		var zone string
		if err := tx.QueryRow(ctx, `SELECT w.timezone FROM recordings r JOIN nas_media_keep20_effective_windows w ON w.stream_id=r.stream_id
 WHERE r.id=$1 AND r.stream_id=$2 AND r.account_id=47 AND NOT w.keep_everything`, sel.RecordingID, sel.StreamID).Scan(&zone); err != nil {
			return m, errors.New("audited slot has no live non-KE authority")
		}
		loc, err := time.LoadLocation(zone)
		if err != nil {
			return m, err
		}
		day, err := time.ParseInLocation(time.DateOnly, sel.LocalDate, loc)
		if err != nil {
			return m, err
		}
		hour := time.Date(day.Year(), day.Month(), day.Day(), 7+sel.DeliveryHour, 0, 0, 0, loc).UTC()
		s := NASKeep20NativeSlot{RecordingID: sel.RecordingID, StreamID: sel.StreamID, nasStitchExactBinding: nasStitchExactBinding{
			LocalDate: sel.LocalDate, DeliveryHour: sel.DeliveryHour, Timezone: zone, HourAt: hour}}
		requested := map[int64]bool{}
		for _, id := range sel.SourceIDs {
			if id <= 0 || requested[id] || seen[id] {
				return m, errors.New("duplicate or invalid audited source ID")
			}
			requested[id] = true
			seen[id] = true
		}
		rows, err := tx.Query(ctx, `SELECT c.id,c.bucket,c.object_key,c.display_path,c.size_bytes,c.sha256,c.clip_start_at,c.clip_end_at,f.verified_at
 FROM recording_clips c JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id AND f.state='present'
 WHERE c.recording_id=$1 AND c.clip_start_at>=$2 AND c.clip_start_at<$2+interval '1 hour' AND c.id=ANY($3)
 ORDER BY c.clip_start_at,c.id`, sel.RecordingID, hour, sel.SourceIDs)
		if err != nil {
			return m, err
		}
		for rows.Next() {
			var n NASKeep20NativeSource
			if err = rows.Scan(&n.ClipID, &n.Bucket, &n.ObjectKey, &n.RelativePath, &n.SizeBytes, &n.SHA256, &n.StartAt, &n.EndAt, &n.InventoryVerifiedAt); err != nil {
				rows.Close()
				return m, err
			}
			if !requested[n.ClipID] {
				rows.Close()
				return m, errors.New("audited source identity differs")
			}
			s.Sources = append(s.Sources, n)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return m, err
		}
		if len(s.Sources) != len(sel.SourceIDs) {
			return m, errors.New("audited slot lacks exact standard NAS source ACK")
		}
		m.Slots = append(m.Slots, s)
	}
	// The independently reviewed admission manifest binds the materialized
	// identities. Re-use the exact dry-run validation; no lock or row write.
	raw, err := json.Marshal(m)
	if err != nil {
		return m, err
	}
	_, err = InstallNASKeep20NativeExact(ctx, tx, m, cleanupSHA(raw), "read-only exact planning", time.Now().Add(time.Hour), false)
	return m, err
}
