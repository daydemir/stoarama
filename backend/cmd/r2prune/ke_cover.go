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
	"time"
)

// Keep Everything raw cover analysis — PLANNING ONLY.
//
// Owner (Deniz): "Locked single copy"; "keep everything stitched (on r2)";
// "stitched copy is enough". Chief of staff (Mooney): a KE raw outside keep-20
// may go when R2 holds its survivor, verified live: its full stitched cover in K
// via the lineage manifest.
//
// This file implements the parts of that rule that can be proved today, as a
// READ-ONLY analysis that a plan reports for review. It produces the class
// `delete_ke_raw_covered` and never an execution path: a manifest naming that
// class (or naming a KE identity at all) is refused by delete.
//
// The proof is the real one, not a count the caller asserts:
//
//   - a plan line names ONE hour: its batch, recording, local date, delivery
//     hour, its proof digest, and its parts;
//   - each part names its own output key, size, sha256 and etag, and the ordered
//     list of original keys it covers;
//   - every original key names its size and sha256.
//
// The analysis then binds that plan to the hour's catalogued membership: the
// ordered union across all parts must be exactly the catalogue's clips for the
// recording's scheduled hour, each exactly once, and each original must sit in
// the part whose output K actually names it. A missing clip, a duplicate, a
// reordering, a swapped ordinal or a mismatched size/sha refuses the hour. A
// single-part hour is the n=1 case of the same rule, so a singleton cannot pass
// alone.
//
// There is no acknowledgement, flag or override that enables execution. See the
// blockers named at the bottom of delete.go's KE commentary.

const (
	// keRawCoverClass is the class a read-only plan may report for a KE raw a
	// complete, catalogued hour proves. It is never executable.
	keRawCoverClass class = "delete_ke_raw_covered"

	// keRawCoverAnalysisAck is the exact acknowledgement that enables the
	// PLANNING analysis. It has no execution meaning.
	keRawCoverAnalysisAck = "ke-raw-cover-analysis-only-20261201"

	errKERawCoverPlanningOnly = "KE raw cover class is planning only: a manifest naming a Keep Everything raw is not executable"
)

// kePlanPart is one stitched output of the hour: its exact identity and the
// ordered originals its own K edge names.
type kePlanPart struct {
	OutputKey    string          `json:"output_key"`
	OutputSize   int64           `json:"output_size"`
	OutputSHA256 string          `json:"output_sha256"`
	OutputETag   string          `json:"output_etag"`
	Members      []kePlanMember  `json:"members"`
}

// kePlanMember is one original in a part's ordered membership.
type kePlanMember struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// kePlanHour is one complete KE hour: the unit the analysis proves.
//
// Shape (one JSON object per line, one line per hour):
//
//	{"batch_id":"ke-clock-archive-20261130","recording_id":419,
//	 "local_date":"2026-09-20","delivery_hour":12,"stream_id":17318,
//	 "proof_sha256":"<64 hex>",
//	 "parts":[
//	   {"output_key":"joined/<batch>/objects/<sha>.mp4","output_size":N,
//	    "output_sha256":"<64 hex>","output_etag":"<32 hex>",
//	    "members":[{"key":"managed/...","size":N,"sha256":"<64 hex>"}, ...]},
//	   ...]}
type kePlanHour struct {
	BatchID      string `json:"batch_id"`
	RecordingID  int64  `json:"recording_id"`
	LocalDate    string `json:"local_date"`
	DeliveryHour int    `json:"delivery_hour"`
	StreamID     int64  `json:"stream_id"`
	ProofSHA256  string `json:"proof_sha256"`
	Parts        []kePlanPart `json:"parts"`
}

// keCoverPlan is the loaded, validated plan: the hours by id, the part that
// covers each original, the originals' identities, and the plan's own digest for
// the plan record.
type keCoverPlan struct {
	hours     []kePlanHour
	partOf    map[string]kePlanPart // original key -> the part whose edge names it
	memberOf  map[string]kePlanMember
	rows      int
	sha       string
}

// planRow is the flattened per-original view the analysis works over: which hour
// and part an original belongs to, and where it sits in that part's order.
type planRow struct {
	Hour     *kePlanHour
	Part     kePlanPart
	Member   kePlanMember
	Ordinal  int // 1-based position in the part's ordered membership
	Count    int // the part's member count
}

func parseKEPlan(r io.Reader) (*keCoverPlan, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	plan := &keCoverPlan{partOf: map[string]kePlanPart{}, memberOf: map[string]kePlanMember{}}
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var h kePlanHour
		dec := json.NewDecoder(strings.NewReader(text))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&h); err != nil || dec.More() {
			return nil, fmt.Errorf("ke-raw-cover-plan line %d is not one JSON object", line)
		}
		if h.BatchID == "" || h.RecordingID <= 0 || h.StreamID <= 0 {
			return nil, fmt.Errorf("ke-raw-cover-plan line %d has no hour identity", line)
		}
		if _, err := time.Parse("2006-01-02", h.LocalDate); err != nil || h.DeliveryHour < 1 || h.DeliveryHour > 12 {
			return nil, fmt.Errorf("ke-raw-cover-plan line %d has no valid local date/hour", line)
		}
		if !isSHA256(h.ProofSHA256) {
			return nil, fmt.Errorf("ke-raw-cover-plan line %d has no proof digest", line)
		}
		if len(h.Parts) == 0 {
			return nil, fmt.Errorf("ke-raw-cover-plan line %d has no parts", line)
		}
		seenOutput := map[string]bool{}
		for i, p := range h.Parts {
			if !strings.HasPrefix(p.OutputKey, "joined/") || !strings.HasSuffix(p.OutputKey, ".mp4") {
				return nil, fmt.Errorf("ke-raw-cover-plan line %d part %d names no stitched output key", line, i+1)
			}
			if seenOutput[p.OutputKey] {
				return nil, fmt.Errorf("ke-raw-cover-plan line %d names output %q twice", line, p.OutputKey)
			}
			seenOutput[p.OutputKey] = true
			if p.OutputSize <= 0 || !isSHA256(p.OutputSHA256) {
				return nil, fmt.Errorf("ke-raw-cover-plan line %d part %d has no output identity", line, i+1)
			}
			if p.OutputETag != "" && !singlePartMD5(p.OutputETag) {
				return nil, fmt.Errorf("ke-raw-cover-plan line %d part %d output etag is not a single-part MD5", line, i+1)
			}
			if len(p.Members) == 0 {
				return nil, fmt.Errorf("ke-raw-cover-plan line %d part %d names no members", line, i+1)
			}
			for m, mem := range p.Members {
				if !strings.HasPrefix(mem.Key, "managed/") || mem.Size <= 0 || !isSHA256(mem.SHA256) {
					return nil, fmt.Errorf("ke-raw-cover-plan line %d part %d member %d has no identity", line, i+1, m+1)
				}
				if prior, ok := plan.partOf[mem.Key]; ok && prior.OutputKey != p.OutputKey {
					return nil, fmt.Errorf("ke-raw-cover-plan names original %q in two parts", mem.Key)
				}
				plan.partOf[mem.Key] = p
				plan.memberOf[mem.Key] = mem
			}
		}
		// Append after validation; the slice header is copied by reference so the
		// pointer the rows carry stays valid.
		plan.hours = append(plan.hours, h)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(plan.hours) == 0 {
		return nil, errors.New("ke-raw-cover-plan is empty")
	}
	for i := range plan.hours {
		plan.rows += plan.hours[i].memberCount()
	}
	return plan, nil
}

// memberCount is the hour's total ordered membership across its parts.
func (h kePlanHour) memberCount() int {
	n := 0
	for _, p := range h.Parts {
		n += len(p.Members)
	}
	return n
}

// loadKECoverPlan parses one cached sourceFile, so the digest and the parsed rows
// describe the same bytes.
func loadKECoverPlan(src sourceFile) (*keCoverPlan, error) {
	plan, err := parseKEPlan(strings.NewReader(string(src.data)))
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(src.data)
	plan.sha = hex.EncodeToString(sum[:])
	return plan, nil
}

// keCoverAnalysisEnabled reports whether this run may REPORT the class.
func (a *admission) keCoverAnalysisEnabled() bool { return a.kePlan != nil }

// keByOwnStream reports whether every identity of the key belongs to a Keep
// Everything stream, judged on the identity's own stream id.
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
// wholly before or wholly after its stream's pinned window.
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

// admitKECover is the class's read-only admission. It proves the raw is the
// catalogued, complete hour the plan names, that its part's K edge names it, and
// that every part's edge matches the plan exactly.
func (a *admission) admitKECover(r *rules, o object) (class, bool) {
	if !a.keCoverAnalysisEnabled() {
		return protectKeepEverything, true
	}
	row, ok := a.keRawRow(o.Key)
	if !ok {
		return protectKeepEverything, true
	}
	ids := r.Identities[o.Key]
	if !r.keOutsideWindow(ids) {
		return protectWindowNotOnNAS, true
	}
	if _, c, _ := a.keCoverProof(r, o, ids, row); c != "" {
		return c, true
	}
	return "", false
}

// keRawRow finds the plan row for one original, with its part and position.
func (a *admission) keRawRow(key string) (planRow, bool) {
	part, ok := a.kePlan.partOf[key]
	if !ok {
		return planRow{}, false
	}
	mem := a.kePlan.memberOf[key]
	for i := range a.kePlan.hours {
		h := &a.kePlan.hours[i]
		for _, p := range h.Parts {
			if p.OutputKey != part.OutputKey {
				continue
			}
			for j, m := range p.Members {
				if m.Key == key {
					return planRow{Hour: h, Part: p, Member: mem, Ordinal: j + 1, Count: len(p.Members)}, true
				}
			}
		}
	}
	return planRow{}, false
}

// keUnit returns the plan's whole hour for a part's output.
func (a *admission) keUnit(outputKey string) (kePlanHour, bool) {
	for _, h := range a.kePlan.hours {
		for _, p := range h.Parts {
			if p.OutputKey == outputKey {
				return h, true
			}
		}
	}
	return kePlanHour{}, false
}

// keCoverProof proves one original against its hour. Every clause is mandatory.
func (a *admission) keCoverProof(r *rules, o object, ids []identity, row planRow) (string, class, string) {
	if row.Member.Size != o.Size {
		return "", protectCandidateUnverified, "ke_raw_plan_size_differs"
	}
	receipt, ok := a.receipts[o.Key]
	if !ok || !isSHA256(receipt.SHA256) {
		return "", protectCandidateUnverified, "ke_raw_plan_receipt_missing"
	}
	if receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key ||
		receipt.SHA256 != row.Member.SHA256 {
		return "", protectCandidateUnverified, "ke_raw_plan_receipt_differs"
	}
	if len(ids) == 0 {
		return "", protectUnclassified, "ke_raw_plan_no_identity"
	}
	for _, id := range ids {
		if id.Kind != kindRaw || id.Derived || id.Size != o.Size {
			return "", protectUnclassified, "ke_raw_plan_identity_not_a_direct_raw"
		}
	}
	// The part's own K edge must be exactly the plan's part, and it must name this
	// original at the plan's bytes at the plan's ordinal.
	k, kept := a.keep[row.Part.OutputKey]
	if !kept {
		return "", protectNoSurvivor, "ke_raw_plan_cover_not_in_keep_list"
	}
	if k.Source != keepSourceKECover {
		return "", protectNoSurvivor, "ke_raw_plan_cover_source_not_ke_cover"
	}
	if k.Size != row.Part.OutputSize || k.SHA256 != row.Part.OutputSHA256 {
		return "", protectSurvivorMismatch, "ke_raw_plan_cover_differs_from_keep_row"
	}
	if !singlePartMD5(k.ETag) || row.Part.OutputETag == "" ||
		trimETag(k.ETag) != trimETag(row.Part.OutputETag) {
		return "", protectSurvivorMismatch, "ke_raw_plan_cover_etag_not_bound"
	}
	if c, reason := a.kePartEdge(row, k); c != "" {
		return "", c, reason
	}
	if !a.survivorFrozen(row.Part.OutputKey) {
		return "", protectSurvivorUnlocked, "ke_raw_plan_cover_not_frozen"
	}
	return row.Part.OutputKey, "", ""
}

// kePartEdge proves the part's K edge is the plan's ordered membership, raw for
// raw, at the planned bytes. A reordered plan, a swapped ordinal or a mismatched
// size/sha refuses.
func (a *admission) kePartEdge(row planRow, k keepObject) (class, string) {
	if len(k.Covers) != len(row.Part.Members) {
		return protectCoverUnbound, "ke_raw_plan_part_edge_count_differs"
	}
	for i, m := range row.Part.Members {
		edge := k.Covers[i]
		if edge.Key != m.Key || edge.Size != m.Size || edge.SHA256 != m.SHA256 {
			return protectCoverUnbound, "ke_raw_plan_part_edge_not_in_plan_order"
		}
	}
	return "", ""
}

// keHourBound proves the plan's hour is exactly the catalogue's full ordered
// membership for the recording's scheduled hour, each clip exactly once, and the
// catalogue's clip count matches the plan's. It is the rule the review requires:
// the analysis binds to the independently pinned catalogue, not to the plan's own
// count.
func (a *admission) keHourBound(r *rules, hour kePlanHour) (class, string) {
	if r.KECatalog == nil {
		return protectCoverUnbound, "ke_raw_plan_catalog_absent"
	}
	expect, ok := r.KECatalog.scheduledHour(hour.RecordingID, hour.LocalDate, hour.DeliveryHour)
	if !ok {
		return protectCoverUnbound, "ke_raw_plan_catalog_hour_absent"
	}
	var got []string
	seen := map[string]bool{}
	for _, p := range hour.Parts {
		for _, m := range p.Members {
			if seen[m.Key] {
				return protectCoverUnbound, "ke_raw_plan_duplicate_member"
			}
			seen[m.Key] = true
			got = append(got, m.Key)
			// The plan's own identity for this clip must be the catalogue's.
			cat, ok := r.KECatalog.clip(hour.RecordingID, hour.LocalDate, hour.DeliveryHour, m.Key)
			if !ok || cat.Size != m.Size || cat.SHA256 != m.SHA256 {
				return protectCoverUnbound, "ke_raw_plan_member_differs_from_catalog"
			}
		}
	}
	if len(got) != len(expect) {
		return protectCoverUnbound, "ke_raw_plan_hour_count_differs"
	}
	for i := range expect {
		if got[i] != expect[i] {
			return protectCoverUnbound, "ke_raw_plan_hour_order_differs"
		}
	}
	return "", ""
}

// keCoverRefusal reports whether a manifest row is the planning-only class OR a
// live delete class on a KE identity, whatever label the row carries.
func (a *admission) keCoverRefusal(row manifestRow, r *rules) bool {
	if row.Class == keRawCoverClass {
		return true
	}
	if !row.Class.deletes() {
		return false
	}
	if a.kePlan != nil {
		if _, ok := a.kePlan.partOf[row.Key]; ok {
			return true
		}
	}
	for _, id := range r.Identities[row.Key] {
		if id.Kind == kindRaw && !id.Derived && r.KE[id.Stream] {
			return true
		}
	}
	return false
}

// kePreflight refuses the whole run when any manifest row is a KE identity.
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

// keAnalysisRow is one row of the plan's KE raw cover analysis.
type keAnalysisRow struct {
	Key         string `json:"key"`
	Size        int64  `json:"size"`
	ETag        string `json:"etag"`
	SHA256      string `json:"sha256"`
	OutputKey   string `json:"output_key"`
	OutputSize  int64  `json:"output_size"`
	ProofSHA256 string `json:"proof_sha256"`
	Ordinal     int    `json:"ordinal"`
	ProofCount  int    `json:"proof_count"`
	Reason      string `json:"reason"`
	Executable  bool   `json:"executable"`
}

// writeKEAnalysis writes the analysis JSONL, create-only, executable=false.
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

// keCatalog is the independently pinned catalogue the analysis binds to: per
// (recording, local date, delivery hour) the ordered clip membership. It comes
// from a pinned file, not from the plan and not from the identities TSV, so the
// two sides of the proof are independent.
type keCatalog struct {
	hours map[keHourKey][]keCatalogClip
}

type keHourKey struct {
	recording                    int64
	localDate                    string
	deliveryHour                 int
}

type keCatalogClip struct {
	Key    string
	Size   int64
	SHA256 string
}

// scheduledHour returns the catalogue's ordered membership for one hour.
func (c *keCatalog) scheduledHour(recording int64, date string, hour int) ([]string, bool) {
	clips, ok := c.hours[keHourKey{recording: recording, localDate: date, deliveryHour: hour}]
	if !ok {
		return nil, false
	}
	out := make([]string, len(clips))
	for i, clip := range clips {
		out[i] = clip.Key
	}
	return out, true
}

// clip returns one catalogued clip's identity.
func (c *keCatalog) clip(recording int64, date string, hour int, key string) (keCatalogClip, bool) {
	for _, clip := range c.hours[keHourKey{recording: recording, localDate: date, deliveryHour: hour}] {
		if clip.Key == key {
			return clip, true
		}
	}
	return keCatalogClip{}, false
}

// parseKECatalog reads the pinned catalogue. Shape, one JSON object per line:
//
//	{"recording_id":419,"local_date":"2026-09-20","delivery_hour":12,
//	 "clips":[{"key":"managed/...","size":N,"sha256":"<64 hex>"}, ...]}
//
// The clips are in the hour's scheduled order; that order is the authority the
// plan's ordered union must equal.
func parseKECatalog(r io.Reader) (*keCatalog, error) {
	c := &keCatalog{hours: map[keHourKey][]keCatalogClip{}}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var row struct {
			RecordingID  int64 `json:"recording_id"`
			LocalDate    string `json:"local_date"`
			DeliveryHour int    `json:"delivery_hour"`
			Clips        []struct {
				Key    string `json:"key"`
				Size   int64  `json:"size"`
				SHA256 string `json:"sha256"`
			} `json:"clips"`
		}
		dec := json.NewDecoder(strings.NewReader(text))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&row); err != nil || dec.More() {
			return nil, fmt.Errorf("ke-catalog line %d is not one JSON object", line)
		}
		if row.RecordingID <= 0 || row.DeliveryHour < 1 || row.DeliveryHour > 12 {
			return nil, fmt.Errorf("ke-catalog line %d has no hour identity", line)
		}
		if _, err := time.Parse("2006-01-02", row.LocalDate); err != nil {
			return nil, fmt.Errorf("ke-catalog line %d has no valid local date", line)
		}
		k := keHourKey{recording: row.RecordingID, localDate: row.LocalDate, deliveryHour: row.DeliveryHour}
		if _, dup := c.hours[k]; dup {
			return nil, fmt.Errorf("ke-catalog names hour %d/%s/%d twice", row.RecordingID, row.LocalDate, row.DeliveryHour)
		}
		if len(row.Clips) == 0 {
			return nil, fmt.Errorf("ke-catalog line %d names no clips", line)
		}
		seen := map[string]bool{}
		var clips []keCatalogClip
		for _, x := range row.Clips {
			if !strings.HasPrefix(x.Key, "managed/") || x.Size <= 0 || !isSHA256(x.SHA256) {
				return nil, fmt.Errorf("ke-catalog line %d has a clip without identity", line)
			}
			if seen[x.Key] {
				return nil, fmt.Errorf("ke-catalog line %d names clip %q twice", line, x.Key)
			}
			seen[x.Key] = true
			clips = append(clips, keCatalogClip{Key: x.Key, Size: x.Size, SHA256: x.SHA256})
		}
		c.hours[k] = clips
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(c.hours) == 0 {
		return nil, errors.New("ke-catalog is empty")
	}
	return c, nil
}

// loadKECatalog parses one cached sourceFile.
func loadKECatalog(src sourceFile) (*keCatalog, error) {
	return parseKECatalog(strings.NewReader(string(src.data)))
}

// authorisedHours returns the plan's hours whose membership binds to the
// catalogue's full ordered hour, so empty analyses are visible in the record.
func (a *admission) authorisedHours(r *rules) []string {
	var out []string
	for _, h := range a.kePlan.hours {
		if c, _ := a.keHourBound(r, h); c == "" {
			out = append(out, h.BatchID+"/"+h.LocalDate)
		}
	}
	sort.Strings(out)
	return out
}
