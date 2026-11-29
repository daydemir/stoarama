package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// --nas-survivor-basis inventory is the owner-approved NAS proof that needs no
// checksums: a NAS inventory row holding the same relative path and the same
// size is evidence enough ("we dont need checksums. but file name plus size
// exact same is fine enough for dupe check", Deniz, 2026-11-29). In this mode
// the --nas-max-age freshness check is replaced by a pinned mutation list: a
// NAS survivor is admitted only when every NAS delete, replace or quarantine
// receipt or permit recorded for its path is strictly earlier than the
// inventory row's verified_at, so no later mutation can have moved the bytes
// the row names. Absent the flag, nothing changes: --nas-max-age still decides.

// basisInventory is the one value --nas-survivor-basis accepts.
const basisInventory = "inventory"

// managedNASPrefix maps a managed R2 key to the NAS relative path that holds
// the same recording: managed/acct-47/<relative_path>.
const managedNASPrefix = "managed/acct-47/"

// streamDay is one row of --best14-complete-days: a stream's local day that is
// complete in the live ledger.
type streamDay struct {
	Stream int64
	Date   string
}

// nasBasis validates --nas-survivor-basis. Only the empty value and the single
// pinned inventory basis are accepted; a value chosen at run time would be a
// different proof from the reviewed one.
func (f ruleFiles) nasBasis() (string, error) {
	switch strings.TrimSpace(f.nasSurvivorBasis) {
	case "":
		return "", nil
	case basisInventory:
		return basisInventory, nil
	}
	return "", fmt.Errorf("--nas-survivor-basis %q is not %q", f.nasSurvivorBasis, basisInventory)
}

// parseNASMutations reads the pinned mutation list: relative_path, at (RFC3339).
// Every row is a NAS delete, replace or quarantine receipt or permit for the
// path, and every one of them must be strictly earlier than the inventory row
// that admits the survivor. A malformed row refuses the run rather than
// dropping the one mutation that would matter.
func parseNASMutations(src sourceFile) (map[string][]time.Time, int, error) {
	out := map[string][]time.Time{}
	rows := 0
	err := src.eachTSV(2, func(c []string) error {
		path, at := c[0], c[1]
		if path == "" {
			return errors.New("empty nas-mutations relative_path")
		}
		if strings.TrimSpace(path) != path || strings.HasPrefix(path, "\uFEFF") {
			return fmt.Errorf("nas-mutations path %q has surrounding whitespace or a byte-order mark", path)
		}
		t, err := time.Parse(time.RFC3339, at)
		if err != nil {
			return fmt.Errorf("nas-mutations %s: at: %w", path, err)
		}
		out[path] = append(out[path], t)
		rows++
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return out, rows, nil
}

// parseCompleteDays reads --best14-complete-days: stream_id, local_date
// (YYYY-MM-DD). A day is complete only when the live ledger says so; a
// malformed or impossible row refuses the run.
func parseCompleteDays(src sourceFile) (map[streamDay]bool, int, error) {
	out := map[streamDay]bool{}
	rows := 0
	err := src.eachTSV(2, func(c []string) error {
		stream, err := strconv.ParseInt(c[0], 10, 64)
		if err != nil || stream <= 0 {
			return fmt.Errorf("best14-complete-days: bad stream id %q", c[0])
		}
		day, err := time.Parse("2006-01-02", c[1])
		if err != nil || day.Format("2006-01-02") != c[1] {
			return fmt.Errorf("best14-complete-days: bad local_date %q", c[1])
		}
		out[streamDay{stream, c[1]}] = true
		rows++
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return out, rows, nil
}

// nasMutatedAtOrAfter reports whether any recorded mutation of path is at or
// after verified: such a row no longer describes the bytes the readback saw.
func nasMutatedAtOrAfter(mutations map[string][]time.Time, path string, verified time.Time) bool {
	for _, at := range mutations[path] {
		if !at.Before(verified) {
			return true
		}
	}
	return false
}

// loadNASInventory loads the rules' view of the inventory basis: the
// --nas-keep20 rows keyed by the managed R2 key their path maps to, the pinned
// mutation instants, and the pinned roster release list. decide needs all three
// to release a window key whose only rule hold is the roster page_link.
func (r *rules) loadNASInventory(in *inputSet, f ruleFiles) error {
	r.NASInventory = map[string]nasReceipt{}
	if f.nasKeep20 == "" {
		return errors.New("--nas-keep20 is required with --nas-survivor-basis inventory")
	}
	src, err := in.file(f.nasKeep20)
	if err != nil {
		return err
	}
	if err := parseNASReceipts(src, r.NASInventory, time.Time{}, false); err != nil {
		return err
	}
	// Re-key by the managed R2 key the row's path names, so a decision needs
	// only the listed key. Two rows mapping to one key disagree about a size the
	// run would rest on, so they refuse it.
	r.NASByKey = map[string]nasReceipt{}
	for path, n := range r.NASInventory {
		key := managedNASPrefix + path
		if prior, ok := r.NASByKey[key]; ok && prior.Size != n.Size {
			return fmt.Errorf("nas-keep20 path %q maps to %q at two sizes, %d and %d", path, key, prior.Size, n.Size)
		}
		r.NASByKey[key] = n
	}
	if f.nasMutations == "" {
		return errors.New("--nas-mutations is required with --nas-survivor-basis inventory")
	}
	mutations, err := in.file(f.nasMutations)
	if err != nil {
		return err
	}
	if r.NASMutations, _, err = parseNASMutations(mutations); err != nil {
		return err
	}
	// The complete-days file is the best-14 gate's other half. The rules do not
	// use its rows, but the run must carry it and it must parse: a plan and its
	// delete pin the same file, so an absent or malformed one refuses both.
	if f.best14CompleteDays == "" {
		return errors.New("--best14-complete-days is required with --nas-survivor-basis inventory")
	}
	days, err := in.file(f.best14CompleteDays)
	if err != nil {
		return err
	}
	if _, _, err := parseCompleteDays(days); err != nil {
		return err
	}
	// The pinned release list is what may leave the roster on the third basis;
	// admission validates each key's own proof, rules only needs the set.
	r.RosterReleased = map[string]bool{}
	for _, path := range f.refuseRelease {
		release, err := in.file(path)
		if err != nil {
			return err
		}
		if _, err := parseRelease(release, r.RosterReleased); err != nil {
			return err
		}
	}
	return nil
}

// keep20RosterReleasedReason is the reason prefix a roster key released on the
// inventory basis carries when it is decided to delete as a keep-20 window key.
const keep20RosterReleasedReason = "keep20_on_nas_roster_released:"

// inventoryRosterRelease reports whether a key leaves the roster on the third
// release basis: the run carries the inventory basis, the pinned release list
// names the key, the bytes it lists are exactly what the key holds, a
// --nas-keep20 row maps to the key at that size with no mutation at or after its
// readback, and the key is inside its keep-20 window. It lifts only the roster
// page_link hold; every other rule that holds the key still protects it.
func (r *rules) inventoryRosterRelease(o object, ids []identity) bool {
	if r.NASBasis != basisInventory || !r.RosterReleased[o.Key] {
		return false
	}
	// Only the roster's own page_link row is released: a served, controller or
	// KE hold carries another reason and is judged on its own.
	if k, ok := r.Keys[o.Key]; !ok || k.Reason != "db:page_link" {
		return false
	}
	// The NAS inventory row is a keep-20 proof, so it releases only a keep-20
	// key: outside the window the owner's rule deletes anyway and no NAS
	// evidence is needed to know it.
	if !r.inKeep20Window(ids) {
		return false
	}
	// A stitch-closure key is still held by the closure, which the owner's
	// conditions keep: only the roster row is released here.
	if r.Closure[o.Key] {
		return false
	}
	return r.nasInventoryHolds(o)
}

// nasInventoryHolds reports whether a --nas-keep20 row maps to the key at the
// listed size, unrestated by any later mutation. It is the name-and-size
// evidence the owner accepted, and the only NAS proof the release basis rests on.
func (r *rules) nasInventoryHolds(o object) bool {
	n, ok := r.NASByKey[o.Key]
	if !ok || n.Size != o.Size {
		return false
	}
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	if err != nil {
		return false
	}
	return !nasMutatedAtOrAfter(r.NASMutations, n.RelativePath, verified)
}

// decideWindowOnInventory decides one in-window key on the inventory basis: the
// --nas-keep20 row whose path maps to the key must list the same size, its
// readback must be no earlier than the R2 object's own last change, and no
// recorded mutation of the path may be as new as that readback. A key with no
// mapping row reports ok false and falls through to the ordinary window rules.
// A roster key released on this basis decides delete here, with the keep-20
// reason; every other key hold and a recent write still protect it.
func (r *rules) decideWindowOnInventory(o object, k kind, ids []identity) (class, string, bool) {
	if _, ok := r.NASByKey[o.Key]; !ok {
		return "", "", false
	}
	released := r.inventoryRosterRelease(o, ids)
	if c, reason, stale := r.nasInventoryStale(o); stale {
		return c, reason, true
	}
	if rule, ok := r.Keys[o.Key]; ok && !released {
		return rule.Class, rule.Reason, true
	}
	if o.MTime >= r.RecentFrom {
		return protectRecentWrite, string(k), true
	}
	if released {
		return deleteWindowOnNAS, keep20RosterReleasedReason + topPrefix(o.Key), true
	}
	return deleteWindowOnNAS, string(k) + ":" + topPrefix(o.Key), true
}

// nasInventoryStale reports the stale class and reason a --nas-keep20 mapping
// row gives an object, or false when the row still describes it: the row must
// map to the key at the listed size, its readback must be no earlier than the
// R2 object's last change, and no recorded mutation of its path may be as new
// as the readback.
func (r *rules) nasInventoryStale(o object) (class, string, bool) {
	n, ok := r.NASByKey[o.Key]
	if !ok {
		return "", "", false
	}
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	switch {
	case err != nil:
		return protectWindowStale, "nas_inventory_verified_at", true
	case n.Size != o.Size:
		return protectWindowStale, "nas_inventory_size_differs", true
	case nasMutatedAtOrAfter(r.NASMutations, n.RelativePath, verified):
		return protectWindowStale, "nas_mutation_at_or_after_verify", true
	case verified.Unix() < o.MTime:
		return protectWindowStale, "r2_object_changed_after_verify", true
	}
	return "", "", false
}

// inKeep20Window reports whether a key's decide path takes the in-window branch:
// some direct catalog identity overlaps its stream's keep-20 window. A raw
// outside its window may not rest on a NAS inventory row. A key carrying a
// derived identity is asked the wider question instead (inventoryWindowCandidate
// below): an inferred interval may name a window no direct row names.
func (r *rules) inKeep20Window(ids []identity) bool {
	if len(ids) == 0 || derivedOnly(ids) {
		return false
	}
	return r.overlapsWindow(ids)
}

// inventoryWindowGate is the keep-20 proof every delete class rests on under the
// inventory basis, and decide runs it before it reports any delete class for a
// candidate it covers - a covered best-14 raw included, because a coverage row
// names a copy of the bytes, not a licence to skip that proof. The candidate's
// own --nas-keep20 row must map its key at the listed size, its readback may not
// be earlier than the R2 object's last change, and no recorded mutation of its
// path may be as new as that readback.
//
// A key carrying ANY derived identity is judged by this gate wherever its
// inferred interval falls, not only where a direct row puts it inside a keep-20
// window: the interval a derived row names is inferred, so it can place a key
// inside a window no direct row names. Such a key passes only when every one of
// its identities passes, and the rules - which carry no complete-days ledger -
// cannot show the best-14 facts an inferred in-window interval would need, so it
// is protected. Every refusal reports the one derived class, so a derived key is
// never mistaken for an ordinary window key whose own row was merely absent.
func (r *rules) inventoryWindowGate(o object, ids []identity) (class, string, bool) {
	if r.NASBasis != basisInventory || !r.inventoryWindowCandidate(ids) {
		return "", "", false
	}
	derived := derivedOnly(ids)
	if _, ok := r.NASByKey[o.Key]; !ok {
		if derived {
			return protectInventoryDerivedIdentity, "derived_identity_without_own_nas_row", true
		}
		return protectNASOwnRowMissing, "nas_own_inventory_row_missing", true
	}
	if c, reason, stale := r.nasInventoryStale(o); stale {
		if derived {
			return protectInventoryDerivedIdentity, "derived_identity_" + reason, true
		}
		return c, reason, true
	}
	if derived && r.inBest14WindowAll(ids) {
		// The best-14 gate needs the ledger's complete local days, which the
		// rules do not carry: an inferred in-window interval is protected here
		// rather than deleted on a claim this run cannot prove.
		return protectInventoryDerivedIdentity, "derived_identity_in_best14_window", true
	}
	return "", "", false
}

// inventoryWindowCandidate reports whether a key's delete classes rest on the
// inventory basis's keep-20 proof: any key with a derived identity, wherever its
// inferred interval falls, and any key a direct identity puts inside its
// stream's keep-20 window. A raw outside every window on direct rows alone is an
// ordinary outside-window delete that needs no NAS evidence.
func (r *rules) inventoryWindowCandidate(ids []identity) bool {
	return len(ids) > 0 && (derivedOnly(ids) || r.inKeep20Window(ids))
}

// loadNASMutations loads the admission's own view of the pinned mutation list.
func (a *admission) loadNASMutations(in *inputSet, path string) error {
	src, err := in.file(path)
	if err != nil {
		return err
	}
	set, rows, err := parseNASMutations(src)
	if err != nil {
		return err
	}
	a.nasMutations, a.nasMutationCount = set, rows
	return nil
}

// loadCompleteDays loads --best14-complete-days for the best-14 gate.
func (a *admission) loadCompleteDays(in *inputSet, path string) error {
	src, err := in.file(path)
	if err != nil {
		return err
	}
	set, rows, err := parseCompleteDays(src)
	if err != nil {
		return err
	}
	a.completeDays, a.completeDayCount = set, rows
	return nil
}

// admitNASInventory is the inventory-basis admission of a candidate whose
// survivor is a NAS copy: the same relative path and the same size on the NAS
// are proof enough, provided the path was not mutated at or after its readback,
// the candidate is inside the keep-20 window, and - for a candidate inside its
// stream's best-14 window - its stream-days are complete and a covering output
// is a served keep row. No candidate SHA-256 is required; a receipt, when the
// run carries one, must still describe the listed object.
//
// The requirement is the candidate's OWN row, not the survivor's: a NAS
// inventory row proves the bytes of the path it names, so a candidate may only
// rest on the row mapping its own key (key == "managed/acct-47/" +
// relative_path at the candidate's size). An R2 survivor - a cover, a page key
// - never stands in for that: the survivor may be an R2 cover, but the
// candidate's own NAS row is still what the keep-20 proof names, and the R2
// survivor's proof is re-run separately below.
func (a *admission) admitNASInventory(r *rules, o object, row survivorRow) (class, bool) {
	s := row.Survivor
	if s.RelativePath == "" || s.Kind != "same" || s.Size != o.Size {
		return protectSurvivorMismatch, true
	}
	n, ok := a.nas[s.RelativePath]
	if !ok || n.Size != s.Size || n.Size != o.Size {
		return protectSurvivorUnverified, true
	}
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	if err != nil {
		return protectSurvivorUnverified, true
	}
	if nasMutatedAtOrAfter(a.nasMutations, s.RelativePath, verified) {
		return protectSurvivorMutated, true
	}
	// A NAS inventory row is a keep-20 proof: the NAS lane never deletes those
	// paths, so the copy is there for the window and not for a key outside it. A
	// key carrying a derived identity is judged by the wider question, exactly
	// as the rules did, because its inferred interval is what names its window.
	if !r.inventoryWindowCandidate(r.Identities[o.Key]) {
		return protectNASOutsideWindow, true
	}
	// A candidate receipt, when the run carries one, still has to describe the
	// listed object: the NAS proof is name and size, not a licence for another
	// size or ETag.
	if receipt, ok := a.receipts[o.Key]; ok {
		if receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key {
			return protectCandidateUnverified, true
		}
	}
	return "", false
}

// inventoryGates applies the inventory basis's per-candidate proofs to any key
// whose delete classes rest on them, whatever survivor its row names: the
// candidate's own NAS inventory row (the owner's keep-20-on-NAS rule) and, when
// the candidate is inside its stream's best-14 window, the two best-14 facts. It
// is a no-op for a key the pinned policy does not put inside its keep-20 window;
// such a key is an ordinary outside-window delete that no NAS evidence is needed
// for.
//
// A key carrying any derived identity is judged here wherever its inferred
// interval falls, because that inference can name a window no direct row names.
// It passes only when it passes both gates; otherwise it is reported as
// protect_inventory_derived_identity rather than as the finer refusal, so an
// inferred identity is never mistaken for a catalogued one.
func (a *admission) inventoryGates(r *rules, o object) (class, bool) {
	ids := r.Identities[o.Key]
	derived := derivedOnly(ids)
	if !derived && !r.inKeep20Window(ids) {
		return "", false
	}
	if c, held := a.admitOwnNASRow(o); held {
		if derived {
			return protectInventoryDerivedIdentity, true
		}
		return c, true
	}
	if f := a.best14GateFor(r, o); f != nil {
		if derived {
			return protectInventoryDerivedIdentity, true
		}
		return f.class, true
	}
	return "", false
}

// admitOwnNASRow proves the candidate's own NAS inventory row: the row mapping
// exactly this key (managed/acct-47/<relative_path>) at exactly its listed size,
// read back no earlier than the R2 object's own last change and unrestated by
// any mutation at or after that readback. It is the keep-20 evidence the owner
// approved, and an R2 survivor is never a substitute for it.
func (a *admission) admitOwnNASRow(o object) (class, bool) {
	if !strings.HasPrefix(o.Key, managedNASPrefix) {
		return protectNASOwnRowMissing, true
	}
	path := strings.TrimPrefix(o.Key, managedNASPrefix)
	if path == "" {
		return protectNASOwnRowMissing, true
	}
	n, ok := a.nas[path]
	if !ok {
		return protectNASOwnRowMissing, true
	}
	if n.Size != o.Size {
		return protectNASOwnRowMissing, true
	}
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	if err != nil {
		return protectSurvivorUnverified, true
	}
	if verified.Unix() < o.MTime {
		// The R2 object changed after the readback that names it: the row
		// describes bytes the listing no longer carries.
		return protectWindowStale, true
	}
	if nasMutatedAtOrAfter(a.nasMutations, path, verified) {
		return protectSurvivorMutated, true
	}
	return "", false
}

// gateFailure is one best-14 gate refusal: the class to report and which half of
// the proof failed, for the boundary's error detail.
type gateFailure struct {
	class  class
	detail string
}

// best14GateFor applies the best-14 gate to a candidate the rules and the pinned
// policy put inside its stream's best-14 window: both facts the owner's
// conditions name must hold, or the candidate is protected. A candidate outside
// its stream's window needs neither, because the best-14 claim is not what holds
// it. It returns nil when the gate does not apply or both facts hold.
//
// A key carrying a derived identity is judged over EVERY identity, derived rows
// included: an inferred interval may name a best-14 window no direct row names,
// so the narrower question would pass a key the wider one holds.
func (a *admission) best14GateFor(r *rules, o object) *gateFailure {
	ids := r.Identities[o.Key]
	inWindow := r.inBest14Window(ids)
	if derivedOnly(ids) {
		inWindow = r.inBest14WindowAll(ids)
	}
	if !inWindow {
		return nil
	}
	if f := a.best14DayFailure(r, ids); f != nil {
		return f
	}
	if len(a.best14ServedCovers(o, r.Best14Coverage[o.Key])) == 0 {
		return &gateFailure{protectBest14CoverUnserved, "no served K cover"}
	}
	return nil
}

// best14DayFailure reports the first best-14 window day of a key's direct
// catalog rows that the live ledger does not call complete. A row with no
// interval cannot name a day at all, so it fails the day half.
func (a *admission) best14DayFailure(r *rules, ids []identity) *gateFailure {
	for _, id := range ids {
		if id.Start <= 0 || id.End <= id.Start {
			return &gateFailure{protectBest14DayIncomplete, "identity without an interval"}
		}
		loc := r.streamLocation(id.Stream)
		for _, day := range localDays(id.Start, id.End, loc) {
			if !a.completeDays[streamDay{id.Stream, day}] {
				return &gateFailure{protectBest14DayIncomplete, fmt.Sprintf("stream %d day %s", id.Stream, day)}
			}
		}
	}
	return nil
}

// best14ServedCovers returns the distinct covering outputs of a best-14
// candidate that are keep-list rows from the served generation at the size the
// owner's coverage row recorded.
func (a *admission) best14ServedCovers(o object, rows []coverageRow) []keepObject {
	var out []keepObject
	seen := map[string]bool{}
	for _, c := range rows {
		if c.RawSize != o.Size || seen[c.OutputKey] {
			continue
		}
		k, ok := a.keep[c.OutputKey]
		if !ok || k.Source != keepSourceServed || k.Size != c.OutputSize {
			continue
		}
		seen[c.OutputKey] = true
		out = append(out, k)
	}
	return out
}

// localDay is the calendar day an instant falls on in loc, and localDays every
// local calendar day a clip's span touches there. The complete-days file names
// the ledger's local dates, so both are computed in the stream's own timezone
// from the pinned policy, never in UTC: a Seoul clip at 08:00 local is on that
// local day, not the UTC one before it.
func localDay(unix int64, loc *time.Location) string {
	return time.Unix(unix, 0).In(loc).Format("2006-01-02")
}

// localDays names EVERY local day a clip's span touches, in order, not only the
// two the span's ends fall on: a clip running three local days holds bytes on
// the middle one too, and the complete-days gate must judge it as well. A clip
// ending exactly at local midnight holds no bytes on the next day, so it names
// no day it does not touch.
func localDays(start, end int64, loc *time.Location) []string {
	last := end - 1
	if last < start {
		last = start
	}
	var out []string
	for at := time.Unix(start, 0).In(loc); ; {
		out = append(out, at.Format("2006-01-02"))
		// The next local midnight, advanced in the stream's own zone so a span
		// crossing a DST change still names the calendar days it really touches.
		next := time.Date(at.Year(), at.Month(), at.Day()+1, 0, 0, 0, 0, loc)
		if next.Unix() > last || next.Unix() <= at.Unix() {
			return out
		}
		at = next
	}
}
