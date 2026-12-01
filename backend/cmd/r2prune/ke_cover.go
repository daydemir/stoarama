package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

)

// Keep Everything raw cover analysis — PLANNING ONLY.
//
// Owner (Deniz, Nov 28/29): "Locked single copy"; "keep everything stitched (on
// r2)"; "stitched copy is enough". Chief of staff (Mooney): a KE raw outside
// keep-20 may go when R2 holds its survivor, verified live: its full stitched
// cover in K via the lineage manifest.
//
// This file implements the parts of that rule that can be proved today: which KE
// raws a pinned cover plan names, whether each is genuinely covered original by
// original at its exact bytes, and whether the cover is a live ke-cover K row.
// It produces the class `delete_ke_raw_covered` for a READ-ONLY plan, so a
// reviewer can see the exact candidate set and its proof.
//
// It deliberately implements NO execution. A plan that names a KE raw is not
// executable, and delete refuses such a manifest outright:
//
//   - the class carries no survivor row, and the R2 DELETE is unconditional (R2
//     ignores If-Match on DELETE; DeleteObjectExact is retired), so the wire
//     cannot be bound to the bytes the plan proved;
//   - hashes of the caller's own files are not an authoritative predecessor: they
//     prove what the operator showed this run, not what the publisher will serve;
//   - nothing here excludes a concurrent writer, drains already-issued writes, or
//     serializes K, roster and hold changes through the DELETE.
//
// Those are production blockers, not configuration. Until an authoritative
// publisher CAS (preserving source and coverage edges, with an immutable
// recoverable ordered proof across generations), a shared fence that revalidates
// policy and drains issued writes, and target-replacement serialization through
// DELETE and reconciliation all exist, the class stays planning-only. There is no
// acknowledgement, flag or override that enables execution.

const (
	// keRawCoverClass is the class a read-only plan may report for a KE raw that a
	// pinned cover plan names and proves. It is never executable: deleteRefusesKE.
	keRawCoverClass class = "delete_ke_raw_covered"

	// keRawCoverAnalysisAck is the exact acknowledgement that enables the
	// PLANNING analysis. It has no execution meaning.
	keRawCoverAnalysisAck = "ke-raw-cover-analysis-only-20261201"

	// errKERawCoverPlanningOnly is the refusal delete returns for any manifest that
	// names a KE raw. It is never a configuration error: no flag lifts it.
	errKERawCoverPlanningOnly = "KE raw cover class is planning only: a manifest naming a Keep Everything raw is not executable"
)

// keCoverPlanRow is one pinned analysis row: one original raw, the exact
// stitched cover whose K row names it, and the immutable ordered proof that binds
// the two.
//
// Shape (one JSON object per line):
//
//	{"raw_key":"managed/...","raw_size":N,"raw_sha256":"<64 hex>",
//	 "cover_key":"joined/<batch>/objects/<64 hex>.mp4","cover_size":N,
//	 "cover_sha256":"<64 hex>","cover_etag":"<32 hex>",
//	 "proof_sha256":"<64 hex>","ordinal":K,"proof_count":N}
//
// ordinal/proof_count are the immutable ordered proof: the raw's position in its
// hour and how many raws that hour binds to the cover. A cover must name the
// whole hour, so a partial cover is refused rather than analysed as covered.
type keCoverPlanRow struct {
	RawKey      string `json:"raw_key"`
	RawSize     int64  `json:"raw_size"`
	RawSHA256   string `json:"raw_sha256"`
	CoverKey    string `json:"cover_key"`
	CoverSize   int64  `json:"cover_size"`
	CoverSHA256 string `json:"cover_sha256"`
	CoverETag   string `json:"cover_etag"`
	ProofSHA256 string `json:"proof_sha256"`
	Ordinal     int    `json:"ordinal"`
	ProofCount  int    `json:"proof_count"`
}

// keCoverPlan is the loaded, validated analysis plan: the rows by raw key, the
// covers they name, and the plan's own digest for the plan record.
type keCoverPlan struct {
	byRaw  map[string]keCoverPlanRow
	covers map[string]bool
	rows   int
	sha    string
}

// rawOrder is the per-cover ordered proof: ordinal -> raw key. It must be
// exactly contiguous 1..proof_count with no repeats, or the plan refuses.
type rawOrder map[string]map[int]string

func parseKECoverPlan(r io.Reader) (map[string]keCoverPlanRow, rawOrder, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	rows := map[string]keCoverPlanRow{}
	order := rawOrder{}
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var row keCoverPlanRow
		dec := json.NewDecoder(strings.NewReader(text))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&row); err != nil || dec.More() {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d is not one JSON object", line)
		}
		if row.RawKey != strings.TrimSpace(row.RawKey) || !strings.HasPrefix(row.RawKey, "managed/") {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d names no managed raw key", line)
		}
		if row.RawSize <= 0 {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d has no positive raw size", line)
		}
		if !isSHA256(row.RawSHA256) {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d has no valid raw sha256", line)
		}
		if !strings.HasPrefix(row.CoverKey, "joined/") || !strings.HasSuffix(row.CoverKey, ".mp4") {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d names no stitched cover key", line)
		}
		if row.CoverSize <= 0 || !isSHA256(row.CoverSHA256) {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d has no valid cover identity", line)
		}
		// A cover must be a single-part MD5 or empty: only a content digest can
		// bind the bytes, and a multipart etag digests a part layout instead.
		if row.CoverETag != "" && !singlePartMD5(row.CoverETag) {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d cover etag is not a single-part MD5", line)
		}
		if !isSHA256(row.ProofSHA256) {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d has no proof digest", line)
		}
		if row.Ordinal < 1 || row.ProofCount < 1 || row.Ordinal > row.ProofCount {
			return nil, nil, fmt.Errorf("ke-raw-cover-plan line %d has an invalid ordinal", line)
		}
		if prior, ok := rows[row.RawKey]; ok {
			if prior != row {
				return nil, nil, fmt.Errorf("ke-raw-cover-plan names raw %q twice with different rows", row.RawKey)
			}
			continue
		}
		rows[row.RawKey] = row
		byOrd := order[row.CoverKey]
		if byOrd == nil {
			byOrd = map[int]string{}
			order[row.CoverKey] = byOrd
		}
		if other, ok := byOrd[row.Ordinal]; ok && other != row.RawKey {
			return nil, nil, fmt.Errorf("cover %q ordinal %d names two raws", row.CoverKey, row.Ordinal)
		}
		byOrd[row.Ordinal] = row.RawKey
	}
	if err := sc.Err(); err != nil {
		return nil, nil, err
	}
	if len(rows) == 0 {
		return nil, nil, errors.New("ke-raw-cover-plan is empty")
	}
	// The immutable ordered proof: every cover must name exactly
	// 1..proof_count, each once. A hole or a repeat is a partial or duplicated
	// cover and refuses the whole plan.
	//
	// proof_count is UNIFORM across a cover's siblings: every row naming the same
	// cover must declare the same count. Taking the maximum would let a partial
	// unit pad itself with one inflated row, so a disagreement refuses instead.
	for cover := range order {
		var count int
		for _, row := range rows {
			if row.CoverKey != cover {
				continue
			}
			if count == 0 {
				count = row.ProofCount
			} else if row.ProofCount != count {
				return nil, nil, fmt.Errorf("cover %q declares two proof counts %d and %d", cover, count, row.ProofCount)
			}
		}
		byOrd := order[cover]
		if len(byOrd) != count {
			return nil, nil, fmt.Errorf("cover %q binds %d raws, its proof_count is %d", cover, len(byOrd), count)
		}
		for i := 1; i <= count; i++ {
			if _, ok := byOrd[i]; !ok {
				return nil, nil, fmt.Errorf("cover %q has no raw at ordinal %d", cover, i)
			}
		}
		// One proof digest per cover: every row naming it must agree.
		var digest string
		for _, row := range rows {
			if row.CoverKey != cover {
				continue
			}
			if digest == "" {
				digest = row.ProofSHA256
			} else if digest != row.ProofSHA256 {
				return nil, nil, fmt.Errorf("cover %q names two proof digests", cover)
			}
		}
	}
	return rows, order, nil
}

// loadKECoverPlan reads, hashes and validates the pinned analysis plan from ONE
// buffer. The digest and the parsed rows therefore describe the same bytes: a
// path re-read between the hash and the parse would let the two disagree, which
// is exactly the mismatch this class must never have.
func loadKECoverPlan(path string) (*keCoverPlan, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rows, _, err := parseKECoverPlan(strings.NewReader(string(data)))
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	covers := map[string]bool{}
	keys := make(map[string]bool, len(rows))
	for _, row := range rows {
		covers[row.CoverKey] = true
		keys[row.RawKey] = true
	}
	return &keCoverPlan{byRaw: rows, covers: covers, rows: len(rows),
		sha: hex.EncodeToString(sum[:])}, nil
}

// keCoverAnalysisEnabled reports whether this run may REPORT the class for
// planning. It is analysis only: it never authorises a DELETE.
func (a *admission) keCoverAnalysisEnabled() bool { return a.kePlan != nil }

// keByOwnStream reports whether every identity of the key belongs to a Keep
// Everything stream, judged on the identity's own stream id. It deliberately
// ignores the folder set: a key held only by a KE folder's name is not proven to
// belong to a stream whose window this analysis may reason about, so it stays KE.
func (r *rules) keByOwnStream(ids []identity) bool {
	if len(ids) == 0 {
		return false
	}
	for _, id := range ids {
		if id.Derived || !r.KE[id.Stream] {
			return false
		}
	}
	return true
}

// keOutsideWindow reports whether every identity of the key has a real interval
// that lies wholly before or wholly after its stream's pinned window. r.Windows
// is the controller's stream_window rows for every stream, Keep Everything
// included: KE is a separate set (r.KE), never a window filter, so this is the
// KE-inclusive basis the class needs and not the ordinary gate that excludes KE.
// A stream the policy does not name, a missing interval and a zero-length span
// all fail, so the analysis protects rather than guesses.
func (r *rules) keOutsideWindow(ids []identity) bool {
	if len(ids) == 0 {
		return false
	}
	for _, id := range ids {
		win, ok := r.Windows[id.Stream]
		if !ok || id.Start <= 0 || id.End <= id.Start {
			return false
		}
		if !(id.End <= win.Start || id.Start >= win.End) {
			return false
		}
	}
	return true
}

// admitKECover is the class's read-only admission. It proves the same facts a
// reviewer must check before any future execution design: the plan names the raw
// at exactly its bytes, the raw's own stream is Keep Everything, the raw is
// outside its stream's window on the KE-inclusive basis, its covering output is a
// ke-cover K row at the plan's bytes, that row names the raw original by
// original, and the cover is a protected primary. Any failure protects with its
// own class.
//
// It returns "" and admits the class for the PLAN only. delete refuses it.
func (a *admission) admitKECover(r *rules, o object) (class, bool) {
	if !a.keCoverAnalysisEnabled() {
		return protectKeepEverything, true
	}
	row, ok := a.kePlan.byRaw[o.Key]
	if !ok {
		return protectKeepEverything, true
	}
	ids := r.Identities[o.Key]
	// Outside keep-20 on the KE-inclusive basis. A raw with no interval, a
	// stream the policy does not name, or a raw inside the window keeps it.
	if !r.keOutsideWindow(ids) {
		return protectWindowNotOnNAS, true
	}
	if _, c, _ := a.keCoverProof(r, o, ids, row); c != "" {
		return c, true
	}
	return "", false
}

// keUnitFor returns the plan's whole unit for the cover a row names, in ordinal
// order, so the sibling and cardinality proofs see the unit and not one row.
func (a *admission) keUnitFor(cover string) []keCoverPlanRow {
	var out []keCoverPlanRow
	for _, row := range a.kePlan.byRaw {
		if row.CoverKey == cover {
			out = append(out, row)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ordinal < out[j].Ordinal })
	return out
}

// keCoverProof proves the cover custody for one planned raw and returns the
// covering output key, or a protect class and reason. Every clause is mandatory.
func (a *admission) keCoverProof(r *rules, o object, ids []identity, row keCoverPlanRow) (string, class, string) {
	// The candidate must be exactly the object the plan pinned.
	if row.RawSize != o.Size {
		return "", protectCandidateUnverified, "ke_raw_plan_size_differs"
	}
	receipt, ok := a.receipts[o.Key]
	if !ok || !isSHA256(receipt.SHA256) {
		return "", protectCandidateUnverified, "ke_raw_plan_receipt_missing"
	}
	if receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key {
		return "", protectCandidateUnverified, "ke_raw_plan_receipt_differs"
	}
	if receipt.SHA256 != row.RawSHA256 {
		return "", protectCandidateUnverified, "ke_raw_plan_sha_differs"
	}
	// Every identity must be a direct catalog raw at the listed size.
	if len(ids) == 0 {
		return "", protectUnclassified, "ke_raw_plan_no_identity"
	}
	for _, id := range ids {
		if id.Kind != kindRaw || id.Derived || id.Size != o.Size {
			return "", protectUnclassified, "ke_raw_plan_identity_not_a_direct_raw"
		}
	}
	// The covering output must be exactly the K row the plan names, and it must
	// be a ke-cover row: a copy with no protected primary is refused.
	k, kept := a.keep[row.CoverKey]
	if !kept {
		return "", protectNoSurvivor, "ke_raw_plan_cover_not_in_keep_list"
	}
	if k.Source != keepSourceKECover {
		return "", protectNoSurvivor, "ke_raw_plan_cover_source_not_ke_cover"
	}
	if k.Size != row.CoverSize || k.SHA256 != row.CoverSHA256 {
		return "", protectSurvivorMismatch, "ke_raw_plan_cover_differs_from_keep_row"
	}
	if !singlePartMD5(k.ETag) || row.CoverETag == "" || trimETag(k.ETag) != trimETag(row.CoverETag) {
		return "", protectSurvivorMismatch, "ke_raw_plan_cover_etag_not_bound"
	}
	if !k.covers(o.Key, row.RawSize, row.RawSHA256) {
		return "", protectCoverUnbound, "ke_raw_plan_cover_does_not_name_raw"
	}
	// Every sibling edge, not just this raw's: the cover must name exactly the
	// plan's whole unit at exactly the planned bytes, no more and no fewer. A
	// cover naming one raw while the K row names others (or names this raw at
	// different bytes) is not the cover this plan proved.
	if c, reason := a.keCoverSiblings(row, k); c != "" {
		return "", c, reason
	}
	// The cover must be the catalogued FULL unit for its hour: the plan's unit
	// cardinality must equal the catalogue's own clip count for that hour. A
	// partial unit - 349's 34 of 54, 431's 53 of 56 - refuses here.
	if c, reason := r.keUnitCardinality(a.keUnitFor(row.CoverKey)); c != "" {
		return "", c, reason
	}
	if !a.survivorFrozen(row.CoverKey) {
		return "", protectSurvivorUnlocked, "ke_raw_plan_cover_not_frozen"
	}
	return row.CoverKey, "", ""
}

// keCoverSiblings proves the cover's K edge set equals the plan's unit for this
// cover, raw for raw, at the plan's exact bytes. It is the difference between "a
// cover names this raw" and "this cover is the whole unit the plan proved".
func (a *admission) keCoverSiblings(row keCoverPlanRow, k keepObject) (class, string) {
	unit := map[coverRef]bool{}
	for _, sibling := range a.kePlan.byRaw {
		if sibling.CoverKey != row.CoverKey {
			continue
		}
		unit[coverRef{Key: sibling.RawKey, Size: sibling.RawSize, SHA256: sibling.RawSHA256}] = true
	}
	if len(unit) != row.ProofCount {
		return protectCoverUnbound, "ke_raw_plan_unit_differs_from_proof_count"
	}
	if len(k.Covers) != len(unit) {
		return protectCoverUnbound, "ke_raw_plan_cover_edge_count_differs"
	}
	for _, edge := range k.Covers {
		if !unit[coverRef{Key: edge.Key, Size: edge.Size, SHA256: edge.SHA256}] {
			return protectCoverUnbound, "ke_raw_plan_cover_edge_not_in_unit"
		}
	}
	return "", ""
}

// keUnitCardinality proves the planned unit is the catalogued full unit for its
// hour: every raw it names must be a direct catalogued clip of one recording, and
// the unit's raw count must equal the catalog's own clip count for that hour's
// interval. A partial unit - 349's 34 of 54, 431's 53 of 56 - therefore refuses
// on the catalogue's arithmetic, not on a plan author's assertion.
//
// The hour is the unit's own span: the earliest start and latest end of its
// catalogued clips. Every catalogued clip of that recording that starts inside
// the hour is the denominator, so a unit that leaves clips out cannot pass by
// declaring a smaller proof_count.
func (r *rules) keUnitCardinality(unit []keCoverPlanRow) (class, string) {
	if len(unit) == 0 {
		return protectCoverUnbound, "ke_raw_plan_unit_empty"
	}
	var row keCoverPlanRow
	stream := int64(0)
	var start, end int64
	for i, u := range unit {
		ids := r.Identities[u.RawKey]
		if len(ids) != 1 || ids[0].Kind != kindRaw || ids[0].Derived {
			return protectUnclassified, "ke_raw_plan_unit_identity_not_a_direct_raw"
		}
		id := ids[0]
		if i == 0 {
			row, stream, start, end = u, id.Stream, id.Start, id.End
		} else if id.Stream != stream {
			return protectCoverUnbound, "ke_raw_plan_unit_spans_streams"
		}
		if id.Start < start {
			start = id.Start
		}
		if id.End > end {
			end = id.End
		}
	}
	if r.KECatalog == nil {
		return protectCoverUnbound, "ke_raw_plan_catalog_absent"
	}
	total, ok := r.KECatalog.hourClipCount(stream, start, end)
	if !ok {
		return protectCoverUnbound, "ke_raw_plan_catalog_hour_absent"
	}
	if total != row.ProofCount || total != len(unit) {
		return protectCoverUnbound, "ke_raw_plan_unit_cardinality_differs"
	}
	return "", ""
}

// keCatalog is the catalogued clip census the cardinality proof compares against:
// per stream, every catalogued raw clip's start/end, so a unit can be measured
// against its own hour without trusting the plan's count. The identities file is
// per stream, which is exactly the grouping a KE hour needs.
type keCatalog struct {
	byStream map[int64][]keCatalogClip
}

type keCatalogClip struct{ start, end int64 }

// hourClipCount counts catalogued clips of a stream that start inside
// [start,end), which is the hour's own set.
func (c *keCatalog) hourClipCount(stream, start, end int64) (int, bool) {
	clips, ok := c.byStream[stream]
	if !ok {
		return 0, false
	}
	n := 0
	for _, clip := range clips {
		if clip.start >= start && clip.start < end {
			n++
		}
	}
	return n, true
}

// loadKECatalog builds the census from the identities this run loaded. A stream
// whose identities are absent proves nothing, so the caller refuses instead.
func loadKECatalog(r *rules) *keCatalog {
	c := &keCatalog{byStream: map[int64][]keCatalogClip{}}
	for _, ids := range r.Identities {
		for _, id := range ids {
			if id.Kind != kindRaw || id.Derived || id.Start <= 0 || id.End <= id.Start {
				continue
			}
			c.byStream[id.Stream] = append(c.byStream[id.Stream],
				keCatalogClip{start: id.Start, end: id.End})
		}
	}
	if len(c.byStream) == 0 {
		return nil
	}
	return c
}

// keCoverRefusal reports whether a manifest row is the planning-only KE class OR
// names a KE identity, whatever class label the row carries.
//
// The class label alone is not enough: a row that mislabels itself as an ordinary
// class but names a raw this run's KE plan pins, or a raw on a Keep Everything
// stream, is still a KE identity and must refuse. The label is a hint the caller
// supplies; the identity is a fact the run can check.
func (a *admission) keCoverRefusal(row manifestRow, r *rules) bool {
	// The planning-only class itself is refused by name, whatever the key.
	if row.Class == keRawCoverClass {
		return true
	}
	// A row whose class is not a live delete class can never reach the wire, so it
	// is a historical or foreign row: the per-row re-decide below already skips it
	// with a receipt, which is the existing behaviour for a stale manifest and is
	// not something this class should turn into a whole-run abort.
	if !row.Class.deletes() {
		return false
	}
	// A live delete class on a KE identity is the dangerous case this preflight
	// exists for: the row claims it may delete, and the key is Keep Everything.
	// That is the mislabeled 428 raw, and it refuses the whole run.
	if a.kePlanKeys[row.Key] {
		return true
	}
	for _, id := range r.Identities[row.Key] {
		if id.Kind == kindRaw && !id.Derived && r.KE[id.Stream] {
			return true
		}
	}
	return false
}

// kePreflight refuses the whole run when any manifest row is a KE identity. It is
// delete's hard gate and runs after the rules load, before the object store is
// opened: so no HEAD, no DELETE, no durable intent and no ledger intent can
// happen for a KE row, including a row mislabeled as an ordinary class and a row
// in a later batch of a mixed manifest.
//
// There is no override: the check consults no flag and no acknowledgement. It is
// identity-based, so a caller cannot pass by renaming the class.
func (a *admission) kePreflight(manifest sourceFile, r *rules) error {
	return manifest.eachLine(func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if a.keCoverRefusal(row, r) {
			return fmt.Errorf("%s: %s", errKERawCoverPlanningOnly, row.Key)
		}
		return nil
	})
}

// keAnalysisRow is one row of the plan's KE raw cover analysis: a candidate raw
// and its cover proof, for a reviewer. It is deliberately NOT a manifest row:
// the plan writes it beside the manifest, and delete refuses the class.
type keAnalysisRow struct {
	Key         string `json:"key"`
	Size        int64  `json:"size"`
	ETag        string `json:"etag"`
	SHA256      string `json:"sha256"`
	CoverKey    string `json:"cover_key"`
	ProofSHA256 string `json:"proof_sha256"`
	Ordinal     int    `json:"ordinal"`
	ProofCount  int    `json:"proof_count"`
	Reason      string `json:"reason"`
	Executable  bool   `json:"executable"`
}

// writeKEAnalysis writes the analysis JSONL. It is create-only, like the plan's
// other outputs, and every row records executable=false so the file can never be
// mistaken for a delete manifest.
func writeKEAnalysis(path string, rows []keAnalysisRow) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	for _, row := range rows {
		row.Executable = false
		body, err := json.Marshal(row)
		if err != nil {
			return err
		}
		if _, err := w.Write(append(body, '\n')); err != nil {
			return err
		}
	}
	return w.Flush()
}

// sortRawKeys is used only for stable plan-record output.
func sortRawKeys(m map[string]keCoverPlanRow) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
