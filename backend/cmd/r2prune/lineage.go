package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// --lineage is the third keep-20 proof an old-generation joined output may rest
// on. The output itself is never on the NAS, so its own --nas-keep20 row cannot
// exist; the owner approved proving the raws it was collated from instead
// (Deniz, 2026-11-29): every source raw's exact NAS relative path at its listed
// size, at a readback no recorded mutation of that path is as new as. It is the
// same name-and-size proof --nas-keep20 rests on: "file name plus size exact
// same is fine enough for dupe check".

// The protect reasons a lineage row gives an output whose sources do not prove
// it. Each names the one fact that failed, so a plan says why the output stayed.
const (
	lineageSizeDiffers           = "lineage_size_differs"
	lineageSourceRowMissing      = "lineage_source_nas_row_missing"
	lineageSourceSizeDiffers     = "lineage_source_size_differs"
	lineageSourceVerifiedInvalid = "lineage_source_verified_at_invalid"
	lineageSourceMutated         = "lineage_source_nas_mutated"
	lineageSourceNotCatalogRaw   = "lineage_source_not_a_direct_catalog_raw"
	lineageSourceKeepEverything  = "lineage_source_keep_everything"
	lineageNotOldGeneration      = "lineage_not_old_generation"
	lineageRetireAckMissing      = "lineage_retire_acknowledgement_missing"
	lineageOldGenerationDiffers  = "lineage_old_generation_row_differs"
	lineageRowMissing            = "lineage_row_missing"
)

// lineageSource is one raw a joined output was collated from: the raw's managed
// R2 key, which names its NAS path exactly, and the size it is listed at.
type lineageSource struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
}

// lineageRow is one --lineage row: an old-generation collated output, its listed
// size, and every source raw it was joined from.
type lineageRow struct {
	Key     string          `json:"key"`
	Size    int64           `json:"size"`
	Sources []lineageSource `json:"sources"`
}

// parseLineage reads --lineage rows strictly. A row is decoded whole with
// unknown fields refused: a silently dropped field would leave a source unproved
// on a row the run is about to rest on. A duplicate output key, an empty or
// duplicated source list, an empty key and a non-positive size all refuse the
// run rather than dropping the one row that mattered.
func parseLineage(src sourceFile) (map[string]lineageRow, int, error) {
	out := map[string]lineageRow{}
	err := src.eachLine(func(line string) error {
		var row lineageRow
		dec := json.NewDecoder(strings.NewReader(line))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&row); err != nil {
			return err
		}
		// A second JSON value on the same line is not this row's proof.
		if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
			return errors.New("lineage row carries more than one JSON value")
		}
		if err := row.validate(); err != nil {
			return err
		}
		if _, ok := out[row.Key]; ok {
			return fmt.Errorf("lineage output %q appears twice", row.Key)
		}
		out[row.Key] = row
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return out, len(out), nil
}

// validate refuses a lineage row that cannot stand as a proof of an output's
// sources.
func (r lineageRow) validate() error {
	if err := checkLineageKey(r.Key, "output"); err != nil {
		return err
	}
	if r.Size <= 0 {
		return fmt.Errorf("lineage output %q: non-positive size %d", r.Key, r.Size)
	}
	if len(r.Sources) == 0 {
		return fmt.Errorf("lineage output %q names no sources: an empty list proves nothing", r.Key)
	}
	seen := make(map[string]bool, len(r.Sources))
	for _, s := range r.Sources {
		if err := checkLineageKey(s.Key, "source of "+r.Key); err != nil {
			return err
		}
		if s.Size <= 0 {
			return fmt.Errorf("lineage source %q of %q: non-positive size %d", s.Key, r.Key, s.Size)
		}
		if seen[s.Key] {
			return fmt.Errorf("lineage source %q of %q appears twice", s.Key, r.Key)
		}
		seen[s.Key] = true
	}
	return nil
}

// checkLineageKey refuses an empty, padded or byte-order-marked key: each is a
// different string from the object or path it means to name.
func checkLineageKey(key, what string) error {
	if key == "" {
		return fmt.Errorf("empty lineage %s key", what)
	}
	if strings.TrimSpace(key) != key || strings.HasPrefix(key, "\uFEFF") {
		return fmt.Errorf("lineage %s key %q has surrounding whitespace or a byte-order mark", what, key)
	}
	return nil
}

// nasPathOf names the NAS relative path a managed R2 key maps to.
func nasPathOf(key string) (string, bool) {
	if !strings.HasPrefix(key, managedNASPrefix) {
		return "", false
	}
	path := strings.TrimPrefix(key, managedNASPrefix)
	return path, path != ""
}

// loadLineage loads the rules' view of the pinned --lineage rows. Absent input
// leaves the proof unused: no decision needs it.
func (r *rules) loadLineage(in *inputSet, path string) error {
	r.Lineage = map[string]lineageRow{}
	if path == "" {
		return nil
	}
	src, err := in.file(path)
	if err != nil {
		return err
	}
	rows, _, err := parseLineage(src)
	if err != nil {
		return err
	}
	r.Lineage = rows
	return nil
}

// lineaged reports whether this key is the lineage class's candidate at all: the
// run carries the inventory basis, every identity is a direct catalog collated
// output, the pinned old-generation list names the key under the retirement
// acknowledgement, and a --lineage row names it. A key that is not this
// candidate keeps the ordinary window protection it has today.
func (r *rules) lineaged(o object, ids []identity) (lineageRow, bool) {
	if r.NASBasis != basisInventory || len(ids) == 0 || derivedOnly(ids) || ids[0].Kind != kindCollated {
		return lineageRow{}, false
	}
	row, ok := r.Lineage[o.Key]
	if !ok || !r.retiredRosterHold(o.Key) {
		return lineageRow{}, false
	}
	return row, true
}

// lineageSourcesProven proves every source raw of a row against the rules' NAS
// inventory: the row whose relative path the source key names must list the
// source's size, its readback must parse, and no recorded mutation of that path
// may be as new as the readback. It returns the protect reason of the first fact
// that fails. The output's own size and mtime are not judged here: the source
// rows prove the raws, not the output.
func (r *rules) lineageSourcesProven(row lineageRow) (string, bool) {
	for _, src := range row.Sources {
		n, ok := r.NASByKey[src.Key]
		if !ok {
			return lineageSourceRowMissing, true
		}
		if n.Size != src.Size {
			return lineageSourceSizeDiffers, true
		}
		verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
		if err != nil {
			return lineageSourceVerifiedInvalid, true
		}
		if nasMutatedAtOrAfter(r.NASMutations, n.RelativePath, verified) {
			return lineageSourceMutated, true
		}
	}
	return "", false
}

// lineageSourceIdentities proves every source of a row is what the pinned file
// says it is: a direct catalog raw (never derived, never collated) listed at the
// source's size, and never a Keep Everything recording. A row naming any other
// key cannot stand for the output's inputs, and a Keep Everything source keeps
// the stitched copy on R2 whatever stream the output names.
func (r *rules) lineageSourceIdentities(row lineageRow) (class, string, bool) {
	for _, src := range row.Sources {
		ids := r.Identities[src.Key]
		if len(ids) == 0 {
			return protectLineageUnproven, lineageSourceNotCatalogRaw, true
		}
		for _, id := range ids {
			if id.Kind != kindRaw || id.Derived || id.Size != src.Size {
				return protectLineageUnproven, lineageSourceNotCatalogRaw, true
			}
		}
		if r.keepEverything(src.Key, ids) != "" {
			return protectKeepEverything, lineageSourceKeepEverything, true
		}
	}
	return "", "", false
}

// decideWindowOnLineage decides an in-window old-generation joined output on its
// sources' NAS rows. A key that is not this candidate returns ok false and keeps
// the ordinary window decision. A candidate whose facts do not all hold is
// protected with the reason of the first failing fact and never falls through to
// a delete class.
func (r *rules) decideWindowOnLineage(o object, ids []identity) (class, string, bool) {
	row, ok := r.lineaged(o, ids)
	if !ok {
		return "", "", false
	}
	if row.Size != o.Size {
		return protectLineageUnproven, lineageSizeDiffers, true
	}
	if c, reason, bad := r.lineageSourceIdentities(row); bad {
		return c, reason, true
	}
	if reason, bad := r.lineageSourcesProven(row); bad {
		return protectLineageUnproven, reason, true
	}
	// The output is still held by every other rule: a raw-input stitch-closure
	// member, a served generation or any other key hold, and a recent write.
	// The closure's output_window_input row (this output is in the window) is
	// exactly the case the lineage proof answers: keep-20 stitching runs from
	// the NAS copies its sources were just proven to be, so that row does not
	// hold it (owner-approved lineage basis, 2026-11-29). Only the roster
	// page_link row is otherwise released, exactly as the old-generation case
	// releases it: lineaged already required that row to be the key's only one,
	// so any other hold - a served key, a controller row - makes it no candidate
	// at all and the ordinary window protection below keeps it.
	if r.ClosureInputs[o.Key] {
		return protectStitchClosure, string(kindCollated), true
	}
	if o.MTime >= r.RecentFrom {
		return protectRecentWrite, string(kindCollated), true
	}
	return deleteWindow20dLineageOnNAS, "lineage_on_nas:" + topPrefix(o.Key), true
}

// lineagePins renders the parsed lineage set as values digestOf pins
// unambiguously: each output with the one size it is listed at and every source
// at its size, in a stable order.
func lineagePins(set map[string]lineageRow) []string {
	out := make([]string, 0, len(set))
	for _, key := range sortedKeysOfLineage(set) {
		row := set[key]
		srcs := make([]string, 0, len(row.Sources))
		for _, s := range row.Sources {
			srcs = append(srcs, fmt.Sprintf("%s=%d", s.Key, s.Size))
		}
		sort.Strings(srcs)
		out = append(out, fmt.Sprintf("%s=%d:%s", key, row.Size, strings.Join(srcs, ",")))
	}
	return out
}

// sortedKeysOfLineage returns a lineage set's output keys in a stable order.
func sortedKeysOfLineage(m map[string]lineageRow) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// loadLineageRows loads admission's own view of the pinned --lineage rows.
func (a *admission) loadLineageRows(in *inputSet, path string) error {
	a.lineage = map[string]lineageRow{}
	if path == "" {
		return nil
	}
	src, err := in.file(path)
	if err != nil {
		return err
	}
	rows, n, err := parseLineage(src)
	if err != nil {
		return err
	}
	a.lineage, a.lineageKeys = rows, n
	return nil
}

// lineageSourcesProven is the rules' source proof over admission's own loaded
// bytes: every source's --nas-keep20 row must map its key at the source's size,
// its readback must parse, and no recorded mutation of its path may be as new as
// that readback.
func (a *admission) lineageSourcesProven(row lineageRow) (string, bool) {
	for _, src := range row.Sources {
		path, ok := nasPathOf(src.Key)
		if !ok {
			return lineageSourceRowMissing, true
		}
		n, ok := a.nas[path]
		if !ok {
			return lineageSourceRowMissing, true
		}
		if n.Size != src.Size {
			return lineageSourceSizeDiffers, true
		}
		verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
		if err != nil {
			return lineageSourceVerifiedInvalid, true
		}
		if nasMutatedAtOrAfter(a.nasMutations, n.RelativePath, verified) {
			return lineageSourceMutated, true
		}
	}
	return "", false
}

// admitLineage re-proves a lineage delete independently of the rules: the key is
// the retirement's old-generation case (the roster page_link hold lifted, as
// retiredRosterHold lifts it), the row still names the listing's byte count, the
// pinned old-generation row still lists the key at that size under the
// retirement acknowledgement, every source's NAS inventory row still holds, and
// the best-14 gate every delete class passes still holds. The output's own NAS
// row is never required: its sources are the proof.
func (a *admission) admitLineage(r *rules, o object) (class, bool) {
	if !a.retire {
		return protectLineageUnproven, true
	}
	row, ok := a.lineage[o.Key]
	if !ok {
		return protectLineageUnproven, true
	}
	if size, ok := a.oldGen[o.Key]; !ok || size != o.Size {
		return protectLineageUnproven, true
	}
	if row.Size != o.Size {
		return protectLineageUnproven, true
	}
	if c, _, bad := r.lineageSourceIdentities(row); bad {
		return c, true
	}
	if _, bad := a.lineageSourcesProven(row); bad {
		return protectLineageUnproven, true
	}
	if f := a.best14GateFor(r, o); f != nil {
		return f.class, true
	}
	// A candidate receipt, when the run carries one, must still describe the
	// listed object: the source proof is not a licence for another size or ETag.
	if receipt, ok := a.receipts[o.Key]; ok {
		if receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key {
			return protectCandidateUnverified, true
		}
	}
	return "", false
}

// checkLineageManifest proves every lineage row a manifest names before the run's
// first HEAD: the row still lists the manifest's byte count and every source's
// NAS inventory row still holds. It needs no rules, so it runs at run start,
// where the best-14 gate is re-proved later with the rules in hand.
func (a *admission) checkLineageManifest(manifest sourceFile) error {
	return manifest.eachLine(func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Class != deleteWindow20dLineageOnNAS {
			return nil
		}
		l, ok := a.lineage[row.Key]
		if !ok {
			return fmt.Errorf("lineage has no row for %s: the manifest's source proof is gone", row.Key)
		}
		if l.Size != row.Size {
			return fmt.Errorf("lineage %s lists %d bytes, the manifest %d", row.Key, l.Size, row.Size)
		}
		if reason, bad := a.lineageSourcesProven(l); bad {
			return fmt.Errorf("lineage %s: %s", row.Key, reason)
		}
		return nil
	})
}
