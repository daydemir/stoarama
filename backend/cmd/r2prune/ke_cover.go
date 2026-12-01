package main

import (
	"bufio"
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
	for cover, byOrd := range order {
		var count int
		for _, row := range rows {
			if row.CoverKey == cover && row.ProofCount > count {
				count = row.ProofCount
			}
		}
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

// loadKECoverPlan reads and validates the pinned analysis plan once.
func loadKECoverPlan(path string) (*keCoverPlan, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rows, _, err := parseKECoverPlan(strings.NewReader(string(data)))
	if err != nil {
		return nil, err
	}
	covers := map[string]bool{}
	keys := make(map[string]bool, len(rows))
	for _, row := range rows {
		covers[row.CoverKey] = true
		keys[row.RawKey] = true
	}
	sum, err := fileSHA256(path)
	if err != nil {
		return nil, err
	}
	return &keCoverPlan{byRaw: rows, covers: covers, rows: len(rows), sha: sum}, nil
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
	if _, c, _ := a.keCoverProof(o, ids, row); c != "" {
		return c, true
	}
	return "", false
}

// keCoverProof proves the cover custody for one planned raw and returns the
// covering output key, or a protect class and reason. Every clause is mandatory.
func (a *admission) keCoverProof(o object, ids []identity, row keCoverPlanRow) (string, class, string) {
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
	if !a.survivorFrozen(row.CoverKey) {
		return "", protectSurvivorUnlocked, "ke_raw_plan_cover_not_frozen"
	}
	return row.CoverKey, "", ""
}

// keCoverRefusal reports whether a manifest row names the planning-only KE class.
// It is the single predicate delete uses to refuse a KE row, whatever flags the
// run carries and whichever batch the row falls in.
func keCoverRefusal(row manifestRow) bool { return row.Class == keRawCoverClass }

// deleteRefusesKE is delete's hard gate. Any manifest naming a KE raw row refuses
// the whole run before a durable intent, a ledger intent or a first wire call,
// including a mixed manifest and a KE row in a later batch. There is no override:
// the check does not consult a flag, an acknowledgement or an admission plan.
func deleteRefusesKE(rows []manifestRow) error {
	for _, row := range rows {
		if keCoverRefusal(row) {
			return fmt.Errorf("%s: %s", errKERawCoverPlanningOnly, row.Key)
		}
	}
	return nil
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
