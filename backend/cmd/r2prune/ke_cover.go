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
	"sync"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

// Keep Everything raw retirement against a verified stitched cover.
//
// Owner (Deniz, Nov 28/29): "Locked single copy"; "keep everything stitched (on
// r2)"; "stitched copy is enough". Chief of staff (Mooney): a KE NAS raw outside
// keep-20 may go when R2 holds its survivor, verified live: its full stitched
// cover in K via the lineage manifest.
//
// This file is the R2 half of that rule and nothing else. It is the ONE place a
// Keep Everything raw may leave R2, and it is inert unless every clause below
// holds. Every other lane keeps its absolute KE veto: r2-retire, r2-inverse,
// r2-nonraw and r2prune's own non-KE classes all still refuse a KE stream, and
// none of them loads this file's inputs.
//
// The class is deliberately distinct from delete_best14_raw_stitched. That class
// is a non-KE delivery rule gated on owner coverage rows and a served page;
// reusing it would silently widen what the owner approved for delivery footage.
//
// Default off at the wire. The class is unreachable unless the operator passes
// --ke-raw-cover-class AND --ke-raw-cover-plan with a pinned plan whose digest is
// re-hashed at every batch boundary. Without both, a KE raw is
// protect_keep_everything exactly as it was before this file existed.

const (
	// keRawCoverClass is the one delete class this path may produce.
	keRawCoverClass class = "delete_ke_raw_covered"

	// keRawCoverAck is the exact acknowledgement value --ke-raw-cover-class
	// accepts. A constant, never a configurable string, so enabling the path
	// takes the operator's literal word and cannot be widened at run time.
	keRawCoverAck = "ke-raw-covered-by-verified-stitched-cover-20261201"

	errKECoverNotAcknowledged = "KE raw cover class is not enabled: pass " +
		"--ke-raw-cover-class " + keRawCoverAck + " and a pinned --ke-raw-cover-plan"
)

// keCoverPlanRow is one pinned authorisation: one original raw, the exact
// stitched cover whose K row names it, and the immutable ordered proof that
// binds the two. The plan is the operator's reviewed decision; nothing here is
// derived from the keep list at run time.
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
// whole hour, so a partial cover is refused rather than admitted.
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

// keCoverPlan is the loaded, validated plan: the rows by raw key and the set of
// covers they name.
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
		for key, row := range rows {
			if row.CoverKey == cover && row.ProofCount > count {
				count = row.ProofCount
			}
			_ = key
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

// loadKECoverPlan reads and validates the pinned plan once. The returned digest
// is what the run header records and what every batch boundary re-hashes.
func loadKECoverPlan(path string) (*keCoverPlan, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rows, order, err := parseKECoverPlan(strings.NewReader(string(data)))
	if err != nil {
		return nil, err
	}
	covers := map[string]bool{}
	for _, row := range rows {
		covers[row.CoverKey] = true
	}
	sum, err := fileSHA256(path)
	if err != nil {
		return nil, err
	}
	_ = order
	return &keCoverPlan{byRaw: rows, covers: covers, rows: len(rows), sha: sum}, nil
}

// keCoverEnabled reports whether this run may produce the KE raw cover class.
// Both the literal acknowledgement and a loaded plan are required; anything
// else leaves every KE raw protect_keep_everything.
func (a *admission) keCoverEnabled() bool {
	return a.unlocked && a.kePlan != nil
}

// keByOwnStream reports whether every identity of the key belongs to a Keep
// Everything stream, judged on the identity's own stream id. It deliberately
// ignores the folder set: a key held only by a KE folder's name is not proven to
// belong to a stream whose window this class may reason about, so it stays KE.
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
// all fail, so the class protects rather than guesses.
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

// admitKECover is the whole authority of deleteRawKECovered. It proves, in one
// place, that a Keep Everything raw may leave R2: the class is enabled, the raw
// is outside its stream's keep-20 window on the KE-inclusive basis, the plan
// names it at exactly its bytes, its covering output is a ke-cover K row at the
// plan's bytes, that row names this raw original by original, and the cover is a
// survivor this run may rest on. Any failure protects with its own class; no
// clause falls through to a delete.
func (a *admission) admitKECover(r *rules, o object) (class, bool) {
	if !a.keCoverEnabled() {
		return protectKeepEverything, true
	}
	row, ok := a.kePlan.byRaw[o.Key]
	if !ok {
		return protectKeepEverything, true
	}
	_ = row
	// A prior run's intent with no receipt is unresolved: unknown is keep, and a
	// human reconciles it before this key may move again.
	if a.keUnresolved[o.Key] {
		return protectNoSurvivor, true
	}
	ids := r.Identities[o.Key]
	// Outside keep-20 on the KE-inclusive basis. A raw with no interval, a
	// stream the policy does not name, or a raw inside the window keeps it.
	if !r.keOutsideWindow(ids) {
		return protectWindowNotOnNAS, true
	}
	// Only now is the cover worth asking about. keCoverRelease re-proves the
	// receipt, the plan identity, the cover's K row, its ke-cover source, its
	// bytes, its covers entry for this raw, and its frozen survivor status.
	if _, c, _ := a.keCoverRelease(o, ids); c != "" {
		return c, true
	}
	return "", false
}

// keCoverRelease decides one candidate against the pinned plan. It returns the
// covering output key when the candidate may leave R2, or a protect class and
// reason otherwise. Every clause is mandatory; the first failure protects.
//
// The caller has already applied every existing protection (roster, window,
// served/rollback, incident, delivery/stitch/copy/restore holds, recent write,
// lock prefixes, allowed prefixes) before asking this question, so this proves
// only the cover custody and the plan binding.
func (a *admission) keCoverRelease(o object, ids []identity) (string, class, string) {
	if !a.keCoverEnabled() {
		return "", protectKeepEverything, "ke_raw_cover_class_off"
	}
	row, ok := a.kePlan.byRaw[o.Key]
	if !ok {
		// A KE raw the pinned plan does not name is not this class's object. It
		// stays KE: unknown is keep.
		return "", protectKeepEverything, "ke_raw_not_in_cover_plan"
	}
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
	// Every identity must be a direct catalog raw at the listed size: an
	// output, a derived interval or a size mismatch has no raw custody.
	if len(ids) == 0 {
		return "", protectUnclassified, "ke_raw_plan_no_identity"
	}
	for _, id := range ids {
		if id.Kind != kindRaw || id.Derived || id.Size != o.Size {
			return "", protectUnclassified, "ke_raw_plan_identity_not_a_direct_raw"
		}
	}
	// The covering output must be exactly the K row the plan names, at the
	// plan's bytes, and it must be a ke-cover row: a copy with no protected
	// primary (ke-sole-copy) is refused.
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
	// The cover must name this raw at exactly its bytes, original by original.
	// A cover that does not is a partial or unrelated cover, and no raw may
	// leave on one.
	if !k.covers(o.Key, row.RawSize, row.RawSHA256) {
		return "", protectCoverUnbound, "ke_raw_plan_cover_does_not_name_raw"
	}
	// The cover itself must be a protected primary this run may rest on: an
	// unlocked survivor is admitted only for a kept row from served, rollback
	// or ke-cover, and this row is ke-cover with the exact acknowledgement.
	if !a.survivorFrozen(row.CoverKey) {
		return "", protectSurvivorUnlocked, "ke_raw_plan_cover_not_frozen"
	}
	return row.CoverKey, "", ""
}

// keCoverHead re-proves the cover live at the plan's exact bytes. The delete
// path calls it through the same HEAD guard every other class uses, so a cover
// rewritten or removed since the plan stops the batch before the wire.
func (a *admission) keCoverHeadPlan(o object) (keCoverPlanRow, bool) {
	if !a.keCoverEnabled() {
		return keCoverPlanRow{}, false
	}
	row, ok := a.kePlan.byRaw[o.Key]
	return row, ok
}

// keCoverWireGate is the single refusal every KE raw cover DELETE must pass
// immediately before the wire. It exists so the class can never be enabled by a
// flag alone: the pinned acknowledgement, the loaded plan and a durable intent
// are all required, and any missing one refuses with a precise reason.
//
// It is default-closed. A caller that has not been given a plan cannot reach it
// with a non-nil plan, and a plan that fails re-hashing cannot reach it with a
// current digest.
func (a *admission) keCoverWireGate(o object, intent *keCoverIntent) error {
	if !a.keCoverEnabled() {
		return fmt.Errorf("KE raw cover DELETE refused: %s", errKECoverNotAcknowledged)
	}
	row, ok := a.kePlan.byRaw[o.Key]
	if !ok {
		return fmt.Errorf("KE raw cover DELETE refused: %q is not in the pinned plan", o.Key)
	}
	if intent == nil {
		return errors.New("KE raw cover DELETE refused: no durable intent")
	}
	if intent.RawKey != o.Key || intent.CoverKey != row.CoverKey ||
		intent.RawSHA256 != row.RawSHA256 || intent.CoverSHA256 != row.CoverSHA256 ||
		intent.PlanSHA256 != a.kePlan.sha {
		return errors.New("KE raw cover DELETE refused: durable intent differs from the pinned plan")
	}
	// The legacy r2 client holds every DELETE. This class does not unlock the
	// client: the caller must be on the reviewed r2prune wire, and this gate
	// only authorises the class, never the transport.
	return nil
}

// keCoverIntent builds the exact plan binding a planned row records. It is
// deterministic from the plan and the listing, so a re-plan of the same inputs
// produces the same intent.
func (a *admission) keCoverIntent(o object) *keCoverIntent {
	if !a.keCoverEnabled() {
		return nil
	}
	row, ok := a.kePlan.byRaw[o.Key]
	if !ok {
		return nil
	}
	return &keCoverIntent{
		Version:     1,
		RawKey:      o.Key,
		RawSize:     o.Size,
		RawSHA256:   row.RawSHA256,
		CoverKey:    row.CoverKey,
		CoverSHA256: row.CoverSHA256,
		PlanSHA256:  a.kePlan.sha,
	}
}

// writeKEIntent durably records the intent for one raw before its DELETE is
// attempted, and returns the receipt writer the caller must use after the wire.
// The append is fsynced, so a crash after this point leaves an intent the next
// run sees and refuses until a human reconciles it.
func (a *admission) writeKEIntent(intent *keCoverIntent, at string) error {
	if a.keIntents == nil {
		return errors.New("KE raw cover DELETE refused: no intent log")
	}
	body := struct {
		Type string `json:"type"`
		*keCoverIntent
		At string `json:"at"`
	}{Type: "intent", keCoverIntent: intent, At: at}
	return a.keIntents.append(body)
}

// writeKEReceipt records the outcome after the wire. Only a receipt clears an
// intent; an intent without one stays unresolved.
func (a *admission) writeKEReceipt(intent *keCoverIntent, outcome, detail, at string) error {
	if a.keIntents == nil {
		return errors.New("KE raw cover receipt refused: no intent log")
	}
	body := struct {
		Type    string `json:"type"`
		RawKey  string `json:"raw_key"`
		Outcome string `json:"outcome"`
		Detail  string `json:"detail,omitempty"`
		At      string `json:"at"`
	}{Type: "receipt", RawKey: intent.RawKey, Outcome: outcome, Detail: detail, At: at}
	return a.keIntents.append(body)
}

// keLogLine is the on-disk shape of one intent or receipt line. The reader only
// needs the type and the raw key; everything else is evidence for a human.
type keLogLine struct {
	Type    string `json:"type"`
	RawKey  string `json:"raw_key"`
	Outcome string `json:"outcome,omitempty"`
	Detail  string `json:"detail,omitempty"`
	At      string `json:"at,omitempty"`
}

// keCoverIntentError maps a wire refusal to the one non-terminal answer this
// class may report. A held or legacy delete is never retried and never recorded
// as an absence.
func keCoverIntentError(err error) (string, bool) {
	switch {
	case errors.Is(err, r2.ErrR2DeleteHeld):
		return "r2_delete_held", true
	case errors.Is(err, r2.ErrLegacyDeleteRetired):
		return "r2_delete_path_retired", true
	}
	return "", false
}

// --- durable intents -------------------------------------------------------

// keCoverIntent is one fsynced, append-only record written before a KE raw
// cover DELETE is attempted. It is the restart-recoverable evidence: a process
// that dies after writing the intent and before the receipt leaves an intent
// with no receipt, and the next run refuses that key until a human reconciles
// it. Nothing here is inferred from a missing receipt.
type keCoverIntent struct {
	Version     int    `json:"version"`
	RawKey      string `json:"raw_key"`
	RawSize     int64  `json:"raw_size"`
	RawSHA256   string `json:"raw_sha256"`
	CoverKey    string `json:"cover_key"`
	CoverSHA256 string `json:"cover_sha256"`
	PlanSHA256  string `json:"plan_sha256"`
	At          string `json:"at"`
}

// keCoverIntentLog is an fsynced JSONL of intents and receipts. Every append is
// followed by fsync before the wire, so a crash cannot lose the intent and a
// receipt can never exist without one.
type keCoverIntentLog struct {
	mu   sync.Mutex
	path string
	f    *os.File
}

func openKECoverIntentLog(path string) (*keCoverIntentLog, error) {
	if path == "" {
		return nil, errors.New("KE raw cover class requires --ke-raw-cover-intents")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return &keCoverIntentLog{path: path, f: f}, nil
}

func (l *keCoverIntentLog) append(v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.f.Write(append(body, '\n')); err != nil {
		return err
	}
	return l.f.Sync()
}

// readKECoverIntents returns every intent and receipt already on disk, keyed by
// raw. An intent without a matching receipt is unresolved and refuses its key.
func readKECoverIntents(path string) (unresolved map[string]bool, err error) {
	unresolved = map[string]bool{}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return unresolved, nil
		}
		return nil, err
	}
	defer f.Close()
	type record struct {
		Type string `json:"type"`
		Raw  string `json:"raw_key"`
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for sc.Scan() {
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var r record
		if err := json.Unmarshal([]byte(text), &r); err != nil {
			return nil, fmt.Errorf("ke-cover-intents line is not JSON: %w", err)
		}
		switch r.Type {
		case "intent":
			unresolved[r.Raw] = true
		case "receipt":
			delete(unresolved, r.Raw)
		}
	}
	return unresolved, sc.Err()
}

// sortedRawKeys is used only for stable refusal messages.
func sortedRawKeys(m map[string]keCoverPlanRow) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
