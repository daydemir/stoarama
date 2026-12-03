package kearchive

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

type Exclusion struct {
	UnitID        string  `json:"unit_id"`
	Reason        string  `json:"reason"`
	ClipIDs       []int64 `json:"clip_ids"`
	ReceiptSHA256 string  `json:"receipt_sha256,omitempty"`
}
type PrepareReport struct {
	BundleSHA256 string      `json:"bundle_sha256"`
	RecordingID  int64       `json:"recording_id"`
	LocalDate    string      `json:"local_date"`
	Counts       Counts      `json:"counts"`
	Excluded     []Exclusion `json:"excluded"`
	Disposition  string      `json:"disposition"`
}

func ReadBounded(path string, max int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, errors.New("archive evidence file exceeds bound")
	}
	return b, nil
}
func readLines[T any](raw []byte) ([]T, error) {
	var rows []T
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 4096), MaxReceiptBytes)
	for sc.Scan() {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			return nil, errors.New("empty archive evidence line")
		}
		var row T
		if err := strictJSON(sc.Bytes(), &row); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, sc.Err()
}

// Prepare constructs a deterministic one-recording-day bundle only from the
// exact receipt index and settled object journal. Neither R2 nor a database is
// accessed. The receipt path is derived below the supplied index directory,
// never followed from arbitrary index text.
func Prepare(indexPath, journalPath string, recording int64, date, unitID, endpointSHA string, p Policy) ([]byte, PrepareReport, error) {
	rep := PrepareReport{RecordingID: recording, LocalDate: date, Disposition: "receipt-only candidates; not registered, not survivor or delete eligible"}
	if !AllowedRecording(recording) || !ValidSHA(endpointSHA) || (unitID != "" && (!unitRE.MatchString(unitID) || !strings.HasPrefix(unitID, fmt.Sprintf("%d-%sT", recording, date)))) {
		return nil, rep, errors.New("invalid archive recording or endpoint digest")
	}
	if d, e := time.Parse("2006-01-02", date); e != nil || d.Format("2006-01-02") != date {
		return nil, rep, errors.New("invalid local date")
	}
	idx, err := ReadBounded(indexPath, MaxBundleBytes)
	if err != nil {
		return nil, rep, err
	}
	journal, err := ReadBounded(journalPath, MaxBundleBytes)
	if err != nil {
		return nil, rep, err
	}
	rows, err := readLines[IndexRow](idx)
	if err != nil {
		return nil, rep, err
	}
	objects, err := readLines[JournalRow](journal)
	if err != nil {
		return nil, rep, err
	}
	byUnit := map[string][]JournalRow{}
	for _, j := range objects {
		byUnit[j.UnitID] = append(byUnit[j.UnitID], j)
	}
	b := Bundle{Schema: "stoarama.ke-archive.registration-bundle.v1", RecordingID: recording, LocalDate: date, Bucket: Bucket, EndpointSHA256: endpointSHA, IndexSHA256: Digest(idx), JournalSHA256: Digest(journal)}
	seen := map[string]bool{}
	dayPrefix := fmt.Sprintf("%d-%sT", recording, date)
	root, err := filepath.EvalSymlinks(filepath.Dir(indexPath))
	if err != nil {
		return nil, rep, err
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, rep, err
	}
	for _, row := range rows {
		if row.UnitID == "" || seen[row.UnitID] {
			return nil, rep, errors.New("duplicate or missing receipt index unit")
		}
		seen[row.UnitID] = true
		if row.RecordingID != recording || !strings.HasPrefix(row.UnitID, dayPrefix) || (unitID != "" && row.UnitID != unitID) {
			continue
		}
		if !unitRE.MatchString(row.UnitID) {
			return nil, rep, errors.New("malformed unit ID in index")
		}
		reason := ""
		switch {
		case p.DeniedUnit(row.UnitID):
			reason = "permanent incident unit"
		case row.Status != "staged":
			reason = "not settled staged: " + row.Status
		case row.Parts == 0:
			reason = "no built parts"
		}
		for _, id := range row.ClipIDs {
			if p.DeniedClip(id) {
				reason = "permanent incident source"
			}
		}
		for _, j := range byUnit[row.UnitID] {
			if p.DeniedKey(j.Key) {
				reason = "permanent incident key"
			}
		}
		if reason != "" {
			rep.Excluded = append(rep.Excluded, Exclusion{UnitID: row.UnitID, Reason: reason, ClipIDs: row.ClipIDs})
			continue
		}
		if row.Parts < 0 || row.RefusedParts != 0 {
			return nil, rep, errors.New("invalid staged index counts")
		}
		folder := strconv.FormatInt(recording, 10)
		name := row.UnitID + ".json"
		if filepath.Base(row.ReceiptPath) != name || filepath.Base(filepath.Dir(row.ReceiptPath)) != folder {
			return nil, rep, errors.New("index receipt path does not name exact unit")
		}
		path := filepath.Join(root, folder, name)
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			return nil, rep, err
		}
		if resolved != path {
			return nil, rep, errors.New("receipt path is a symlink or outside receipt root")
		}
		receipt, err := ReadBounded(path, MaxReceiptBytes)
		if err != nil {
			return nil, rep, err
		}
		// An intact but out-of-policy historical release/schema is an
		// exclusion, not evidence transformed into v2. Malformed evidence
		// or any invalid admitted-release receipt still aborts the bundle.
		var header map[string]json.RawMessage
		if err := strictJSON(receipt, &header); err != nil {
			return nil, rep, err
		}
		var schema, release string
		if json.Unmarshal(header["schema"], &schema) != nil || json.Unmarshal(header["release"], &release) != nil || schema == "" || release == "" {
			return nil, rep, errors.New("receipt lacks exact schema/release")
		}
		if schema != "stoarama.ke-archive.unit-receipt.v1" || p.doc.Releases[release] == "" {
			rep.Excluded = append(rep.Excluded, Exclusion{UnitID: row.UnitID, Reason: "unsupported receipt schema or unadmitted release", ClipIDs: row.ClipIDs, ReceiptSHA256: Digest(receipt)})
			continue
		}
		row.ReceiptPath = "" // no machine paths or capabilities in the immutable bundle
		e := BundleUnit{Index: row, Receipt: receipt, ReceiptSHA256: Digest(receipt), Journal: byUnit[row.UnitID]}
		if _, err := validateUnit(e, recording, date, p); err != nil {
			return nil, rep, fmt.Errorf("unit %s: %w", row.UnitID, err)
		}
		b.Units = append(b.Units, e)
	}
	sort.Slice(b.Units, func(i, j int) bool { return b.Units[i].Index.UnitID < b.Units[j].Index.UnitID })
	sort.Slice(rep.Excluded, func(i, j int) bool { return rep.Excluded[i].UnitID < rep.Excluded[j].UnitID })
	if len(b.Units) == 0 {
		return nil, rep, errors.New("no eligible nonempty settled archive receipts in selected date")
	}
	raw, err := json.Marshal(b)
	if err != nil {
		return nil, rep, err
	}
	raw = append(raw, '\n')
	v, err := ParseBundle(raw, Digest(raw), p)
	if err != nil {
		return nil, rep, err
	}
	// Detect a producer changing the index/journal while preparing. Exact
	// receipt bytes are already frozen in the bundle for review.
	idx2, err := ReadBounded(indexPath, MaxBundleBytes)
	if err != nil {
		return nil, rep, err
	}
	j2, err := ReadBounded(journalPath, MaxBundleBytes)
	if err != nil {
		return nil, rep, err
	}
	if Digest(idx2) != b.IndexSHA256 || Digest(j2) != b.JournalSHA256 {
		return nil, rep, errors.New("receipt index or journal changed during prepare")
	}
	rep.BundleSHA256 = v.SHA256
	rep.Counts = v.Counts
	return raw, rep, nil
}

// WriteBundle creates the approved-review artifact once, without clobbering
// another file or leaving a partially published destination on a write error.
func WriteBundle(path string, raw []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".ke-archive-bundle-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(raw); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Link(f.Name(), path)
}
