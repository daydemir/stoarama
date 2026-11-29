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
// outside its window may not rest on a NAS inventory row.
func (r *rules) inKeep20Window(ids []identity) bool {
	if len(ids) == 0 || derivedOnly(ids) {
		return false
	}
	return r.overlapsWindow(ids)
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
// the candidate is inside the keep-20 window, and - for a best-14 candidate -
// its stream-day is complete and its covering output is a served keep row. No
// candidate SHA-256 is required; a receipt, when the run carries one, must
// still describe the listed object.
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
	// paths, so the copy is there for the window and not for a key outside it.
	if !r.inKeep20Window(r.Identities[o.Key]) {
		return protectNASOutsideWindow, true
	}
	// A best-14 raw leaves R2 because a served stitched output already holds its
	// bytes: that claim was re-proved by admit above, and again by its cover's HEAD.
	if receipt, ok := a.receipts[o.Key]; ok {
		if receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key {
			return protectCandidateUnverified, true
		}
	}
	return "", false
}

// best14Gate requires the two best-14 facts the owner's conditions name: the
// candidate's stream-day is complete in the live ledger, and a covering output
// is a keep-list row the live generation serves.
func (a *admission) best14Gate(r *rules, o object, rows []coverageRow) (class, bool) {
	ids := r.Identities[o.Key]
	if len(ids) == 0 || len(a.completeDays) == 0 {
		return protectBest14DayIncomplete, true
	}
	for _, id := range ids {
		if id.Start <= 0 || id.End <= id.Start {
			return protectBest14DayIncomplete, true
		}
		for _, day := range clipDays(id.Start, id.End) {
			if !a.completeDays[streamDay{id.Stream, day}] {
				return protectBest14DayIncomplete, true
			}
		}
	}
	if len(a.best14ServedCovers(o, rows)) == 0 {
		return protectBest14CoverUnserved, true
	}
	return "", false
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

// clipDays names each calendar day a clip's span touches, in UTC: the complete
// days file names the ledger's local dates, and a clip crossing local midnight
// is only admitted when both days it touches are complete there.
func clipDays(start, end int64) []string {
	out := []string{utcDay(start)}
	// A clip ending exactly at midnight on the next day holds no bytes on it.
	last := utcDay(end - 1)
	if last != out[0] {
		out = append(out, last)
	}
	return out
}

// utcDay is the calendar day an instant falls on.
func utcDay(unix int64) string {
	return time.Unix(unix, 0).UTC().Format("2006-01-02")
}
