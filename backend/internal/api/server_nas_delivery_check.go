package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/util"
)

const nasDeliveryCheckMaxAge = 2 * time.Hour

// Report positions are those of the exact sorted map. Nonnegative values
// select a candidate actually opened as a regular file at the expected size.
// Negative values distinguish failures without sending arbitrary NAS paths.
type nasDeliveryCheckCode int

const (
	nasDeliveryMissing    nasDeliveryCheckCode = -1
	nasDeliveryWrongSize  nasDeliveryCheckCode = -2
	nasDeliveryUnmapped   nasDeliveryCheckCode = -3
	nasDeliveryUnreadable nasDeliveryCheckCode = -4
)

type nasDeliveryMapBody struct {
	Generation string            `json:"generation"`
	Files      []NASDeliveryFile `json:"files"`
	MapSHA     string            `json:"map_sha256"`
	ObservedAt time.Time         `json:"observed_at"`
}

type nasDeliveryCheckRequest struct {
	Generation    string                  `json:"generation"`
	MapSHA        string                  `json:"map_sha256"`
	ObservedAt    time.Time               `json:"observed_at"`
	ClientVersion string                  `json:"client_version"`
	Results       []*nasDeliveryCheckCode `json:"results"`
}

type nasDeliveryCheckedFile struct {
	Path      string `json:"path"`
	Key       string `json:"object_key"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
	NASPath   string `json:"nas_path,omitempty"`
	Outcome   string `json:"outcome"`
}

type nasDeliveryCheckedDay struct {
	RecordingID int64                `json:"recording_id"`
	LocalDate   string               `json:"local_date"`
	Covers      []nasCleanupDayCover `json:"covers"`
}

func deliveryCheckMapSHA(generation string, files []NASDeliveryFile) string {
	body, _ := json.Marshal(files)
	sum := sha256.Sum256(append([]byte(generation+"\n"), body...))
	return hex.EncodeToString(sum[:])
}

func (s *Server) nasDeliveryMap(ctx context.Context) (*globalDeliveryRegistry, nasDeliveryMapBody, error) {
	reg, err := s.loadPublicDeliveryRegistry(ctx, "")
	if err != nil {
		return nil, nasDeliveryMapBody{}, err
	}
	served := make([]NASDeliveryServed, 0, len(reg.Files))
	for _, f := range reg.Files {
		served = append(served, NASDeliveryServed{Key: f.Key, Path: f.Path, SHA256: f.SHA256, SizeBytes: f.SizeBytes})
	}
	files, err := NASDeliveryServeMap(ctx, s.pool, nasDeliveryServeConnectionID, served)
	if err != nil {
		return nil, nasDeliveryMapBody{}, err
	}
	return reg, nasDeliveryMapBody{Generation: reg.Generation, Files: files, MapSHA: deliveryCheckMapSHA(reg.Generation, files), ObservedAt: time.Now().UTC()}, nil
}

// The publication naming policy uses delivery slots 01..12 and the week of
// month (1..5), not ISO week. Match the date and the directory's month and
// weekday; no guess based on a clip's start time or its NAS destination.
var deliveryCheckDatePattern = regexp.MustCompile(`_(20[0-9]{2})_([A-Z][a-z]+)_W([1-5])_([A-Z][a-z]+)_hour_(0[1-9]|1[0-2])(_part_(0[1-9]|[1-9][0-9]))?\.mp4$`)

func deliveryCheckDate(path string) (string, bool) {
	parts := strings.Split(path, "/")
	if len(parts) != 4 || !NASListingPathValid(path) {
		return "", false
	}
	m := deliveryCheckDatePattern.FindStringSubmatch(parts[3])
	if m == nil || parts[1] != m[2] || parts[2] != m[4] {
		return "", false
	}
	y, _ := strconv.Atoi(m[1])
	w, _ := strconv.Atoi(m[3])
	for month := time.January; month <= time.December; month++ {
		if month.String() != m[2] {
			continue
		}
		for d := (w-1)*7 + 1; d <= w*7; d++ {
			t := time.Date(y, month, d, 0, 0, 0, 0, time.UTC)
			if t.Month() == month && t.Weekday().String() == m[4] {
				return t.Format(time.DateOnly), true
			}
		}
	}
	return "", false
}

// Reconstruct the exact per-file identity from the live registry and map;
// the report carries only candidate indices and typed outcomes, not paths.
func validateDeliveryCheck(reg *globalDeliveryRegistry, body nasDeliveryMapBody, req nasDeliveryCheckRequest, now time.Time) ([]nasDeliveryCheckedFile, []nasDeliveryCheckedDay, error) {
	if req.Generation != body.Generation || req.MapSHA != body.MapSHA || len(req.Results) != len(body.Files) ||
		len(body.Files) == 0 || req.ObservedAt.After(now) || now.Sub(req.ObservedAt) > nasDeliveryCheckMaxAge {
		return nil, nil, errors.New("stale or different delivery check map")
	}
	byPath := map[string]globalDeliveryObject{}
	for _, f := range reg.Files {
		if _, exists := byPath[f.Path]; exists {
			return nil, nil, errors.New("duplicate registry path")
		}
		byPath[f.Path] = f
	}
	type dayKey struct {
		recording int64
		date      string
	}
	type dayState struct {
		bad   bool
		paths map[string]int64
	}
	days := map[dayKey]*dayState{}
	files := make([]nasDeliveryCheckedFile, 0, len(body.Files))
	selected := map[string]globalDeliveryObject{}
	for i, f := range body.Files {
		o, ok := byPath[f.Path]
		if !ok || o.SizeBytes != f.SizeBytes || o.SHA256 != f.SHA256 {
			return nil, nil, errors.New("registry identity changed")
		}
		date, ok := deliveryCheckDate(f.Path)
		if !ok || o.RecordingID <= 0 {
			return nil, nil, errors.New("unattributed delivery file")
		}
		k := dayKey{o.RecordingID, date}
		d := days[k]
		if d == nil {
			d = &dayState{paths: map[string]int64{}}
			days[k] = d
		}
		x := nasDeliveryCheckedFile{Path: f.Path, Key: o.Key, SHA256: o.SHA256, SizeBytes: o.SizeBytes}
		if req.Results[i] == nil {
			return nil, nil, errors.New("null delivery check outcome")
		}
		code := *req.Results[i]
		switch {
		case code >= 0 && int(code) < len(f.NASPaths):
			x.NASPath = f.NASPaths[code]
			x.Outcome = "present"
			if previous, exists := selected[x.NASPath]; exists && (previous.SHA256 != o.SHA256 || previous.SizeBytes != o.SizeBytes) {
				return nil, nil, errors.New("conflicting NAS path identities")
			}
			selected[x.NASPath] = o
			if !strings.HasPrefix(x.NASPath, "joined/") || !NASListingPathValid(x.NASPath) {
				d.bad = true
			}
			if size, exists := d.paths[x.NASPath]; exists && size != f.SizeBytes {
				d.bad = true
			}
			d.paths[x.NASPath] = f.SizeBytes
		case code == nasDeliveryMissing && len(f.NASPaths) > 0:
			x.Outcome = "missing"
			d.bad = true
		case code == nasDeliveryWrongSize && len(f.NASPaths) > 0:
			x.Outcome = "size_mismatch"
			d.bad = true
		case code == nasDeliveryUnreadable && len(f.NASPaths) > 0:
			x.Outcome = "unreadable"
			d.bad = true
		case code == nasDeliveryUnmapped && len(f.NASPaths) == 0:
			x.Outcome = "unmapped"
			d.bad = true
		default:
			return nil, nil, errors.New("invalid delivery check outcome")
		}
		files = append(files, x)
	}
	out := make([]nasDeliveryCheckedDay, 0, len(days))
	for k, d := range days {
		if d.bad || len(d.paths) == 0 {
			continue
		}
		row := nasDeliveryCheckedDay{RecordingID: k.recording, LocalDate: k.date}
		for p, n := range d.paths {
			row.Covers = append(row.Covers, nasCleanupDayCover{RelativePath: p, SizeBytes: n})
		}
		sort.Slice(row.Covers, func(i, j int) bool { return row.Covers[i].RelativePath < row.Covers[j].RelativePath })
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RecordingID != out[j].RecordingID {
			return out[i].RecordingID < out[j].RecordingID
		}
		return out[i].LocalDate < out[j].LocalDate
	})
	return files, out, nil
}

func (s *Server) handleAccountConnectionDeliveryCheck(w http.ResponseWriter, r *http.Request) {
	cid, ok := s.nasRestoreConnection(r.Context(), w, r)
	if !ok {
		return
	}
	if cid != nasDeliveryServeConnectionID || s.cfg.NASDeliveryServeMode == config.NASDeliveryServeOff {
		util.WriteError(w, 404, "delivery check is off")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 2*1024*1024)
	var req nasDeliveryCheckRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF || req.ClientVersion != nasServeCheckClientVersion {
		util.WriteError(w, 400, "invalid delivery check report")
		return
	}
	ctx := r.Context()
	reg, body, err := s.nasDeliveryMap(ctx)
	if err != nil {
		util.WriteError(w, 503, "delivery map unavailable")
		return
	}
	files, days, err := validateDeliveryCheck(reg, body, req, time.Now())
	if err != nil {
		util.WriteError(w, 409, err.Error())
		return
	}
	data, _ := json.Marshal(files)
	digest := sha256.Sum256(append([]byte(body.Generation+"\n"+body.MapSHA+"\n"), data...))
	resultSHA := hex.EncodeToString(digest[:])
	dayData, _ := json.Marshal(days)
	issues := make([]nasDeliveryCheckedFile, 0)
	var checkedBytes int64
	for _, f := range files {
		checkedBytes += f.SizeBytes
		if f.Outcome != "present" {
			issues = append(issues, f)
		}
	}
	issueData, _ := json.Marshal(issues)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		util.WriteError(w, 503, "delivery check unavailable")
		return
	}
	defer tx.Rollback(ctx)
	// The current live pin and installed release must still be the ones
	// this report names. A report is only a physical stat receipt, never
	// copy/ACK or deletion authority.
	var valid bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM gss_public_generation_pin p,connections c
	 WHERE p.singleton AND p.generation=$1 AND c.id=$3 AND c.client_version=$2)`, body.Generation, req.ClientVersion, nasDeliveryServeConnectionID).Scan(&valid)
	if err != nil || !valid {
		util.WriteError(w, 409, "delivery pin or client changed")
		return
	}
	tag, err := tx.Exec(ctx, `INSERT INTO nas_delivery_check_results(result_sha256,generation,map_sha256,issues,checked_files,checked_bytes)
	 VALUES($1,$2,$3,$4::jsonb,$5,$6) ON CONFLICT DO NOTHING`, resultSHA, body.Generation, body.MapSHA, string(issueData), len(files), checkedBytes)
	if err == nil && tag.RowsAffected() == 1 {
		_, err = tx.Exec(ctx, `INSERT INTO nas_delivery_check_days(result_sha256,recording_id,local_date,covers)
		 SELECT $1,recording_id,local_date,covers FROM jsonb_to_recordset($2::jsonb) AS d(recording_id bigint,local_date date,covers jsonb)`, resultSHA, string(dayData))
	}
	if err == nil {
		_, err = tx.Exec(ctx, `INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
	 VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, resultSHA, req.ObservedAt, req.ClientVersion)
	}
	if err != nil || tx.Commit(ctx) != nil {
		util.WriteError(w, 503, "delivery check storage failed")
		return
	}
	util.WriteJSON(w, 200, map[string]any{"ok": true, "result_sha256": resultSHA, "files": len(files), "complete_days": len(days)})
}

var errCleanupDayServeCheck = errors.New("best14 day lacks a fresh full physical delivery check")

// Only Best-14 raw swaps need the extra check. The existing actual covers
// and client pre-unlink stat checks remain mandatory, including for pad.
func cleanupDayServeCheck(ctx context.Context, q cleanupDayQuerier, u nasCleanupDayUnit) ([]nasCleanupDayCover, error) {
	var loaded, best bool
	var raw []byte
	err := q.QueryRow(ctx, `WITH target AS (
	 SELECT recording_id,local_date FROM nas_cleanup_best14_days
	 WHERE load_id=nas_cleanup_best14_current() AND stream_id=$1 AND local_date=$2::date
	), latest AS (
	 SELECT result_sha256,observed_at FROM nas_delivery_checks ORDER BY observed_at DESC,id DESC LIMIT 1
	)
	SELECT nas_cleanup_best14_loaded($1), EXISTS(SELECT 1 FROM target),
	 (SELECT d.covers FROM target t JOIN latest l ON l.observed_at BETWEEN clock_timestamp()-interval '2 hours' AND clock_timestamp()
	  JOIN nas_delivery_check_results r ON r.result_sha256=l.result_sha256
	  JOIN gss_public_generation_pin p ON p.singleton AND p.generation=r.generation
	  JOIN nas_delivery_check_days d ON d.result_sha256=r.result_sha256 AND d.recording_id=t.recording_id AND d.local_date=t.local_date)`, u.StreamID, u.LocalDate).Scan(&loaded, &best, &raw)
	if err != nil {
		return nil, err
	}
	if !loaded {
		return nil, errCleanupDayServeCheck
	}
	if !best {
		return nil, nil
	}
	var covers []nasCleanupDayCover
	if len(raw) == 0 || json.Unmarshal(raw, &covers) != nil || len(covers) == 0 {
		return nil, errCleanupDayServeCheck
	}
	return covers, nil
}

func mergeDeliveryCheckCovers(covers, served []nasCleanupDayCover) ([]nasCleanupDayCover, error) {
	if len(served) == 0 {
		return covers, nil
	}
	m := map[string]int64{}
	for _, rows := range [][]nasCleanupDayCover{covers, served} {
		for _, c := range rows {
			if !strings.HasPrefix(c.RelativePath, "joined/") || !NASListingPathValid(c.RelativePath) || c.SizeBytes <= 0 {
				return nil, errCleanupDayServeCheck
			}
			if n, ok := m[c.RelativePath]; ok && n != c.SizeBytes {
				return nil, errCleanupDayServeCheck
			}
			m[c.RelativePath] = c.SizeBytes
		}
	}
	out := make([]nasCleanupDayCover, 0, len(m))
	for p, n := range m {
		out = append(out, nasCleanupDayCover{RelativePath: p, SizeBytes: n})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RelativePath < out[j].RelativePath })
	return out, nil
}
