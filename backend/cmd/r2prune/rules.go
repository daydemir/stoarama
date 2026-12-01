package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// class is the one decision recorded for a key. Only delete classes ever
// enter a delete manifest.
type class string

const (
	deleteRawOutsideWindow      class = "delete_raw_outside_window"
	deleteCollatedOutsideWindow class = "delete_collated_outside_window"
	deleteWindowOnNAS           class = "delete_window_20d_on_nas"
	deleteDuplicateOfPageLink   class = "delete_duplicate_of_page_link"
	deleteBest14RawStitched     class = "delete_best14_raw_stitched"
	// deleteOldGenerationOnly names a key the window rules already delete and
	// that only the live delivery roster still held: with the old-generation
	// retirement acknowledgement it leaves R2 with no copy behind it.
	deleteOldGenerationOnly class = "delete_old_generation_only"
	// deleteWindow20dLineageOnNAS names an in-window old-generation joined output
	// whose every source raw is proved on the NAS by --lineage: the output is not
	// on the NAS itself, so its sources' rows are the keep-20 evidence.
	deleteWindow20dLineageOnNAS class = "delete_window_20d_lineage_on_nas"
	protectKeepEverything class = "protect_keep_everything"
	protectLiveSite       class = "protect_live_site"
	protectWindowOnNAS    class = "protect_window_20d_on_nas"
	protectWindowNotOnNAS class = "protect_window_20d_not_on_nas"
	protectWindowStale    class = "protect_window_20d_nas_evidence_stale"
	protectStitchClosure  class = "protect_window_stitch_closure"
	protectNASPipeline    class = "protect_nas_pipeline"
	protectRecentWrite    class = "protect_recent_write"
	protectUnclassified   class = "protect_unclassified"

	// The keep-list admission classes: a delete-class row whose survivor proof
	// does not hold is protected here and never enters the manifest.
	protectKeepList            class = "protect_keep_list"
	protectRefuseList          class = "protect_refuse_list"
	protectNoSurvivor          class = "protect_no_survivor"
	protectCandidateUnverified class = "protect_candidate_unverified"
	protectSurvivorUnprotected class = "protect_survivor_unprotected"
	protectSurvivorUnverified  class = "protect_survivor_unverified"
	protectSurvivorMismatch    class = "protect_survivor_mismatch"
	protectSurvivorUnknown     class = "protect_survivor_unknown"
	protectCoverUnbound        class = "protect_cover_unbound"
	protectOutsidePrefix       class = "protect_outside_allowed_prefix"
	protectSurvivorUnlocked    class = "protect_survivor_unlocked"
	// The inventory-basis classes: a NAS survivor is admitted on its
	// name-and-size inventory row only inside the keep-20 window, only when no
	// mutation of its path is as new as the readback, and a best-14 candidate
	// only whose stream-day is complete and whose covering output is a served K
	// row.
	protectNASOutsideWindow    class = "protect_nas_survivor_outside_window"
	protectSurvivorMutated     class = "protect_survivor_mutated_at_or_after_verify"
	protectNASOwnRowMissing    class = "protect_nas_own_inventory_row_missing"
	protectBest14DayIncomplete class = "protect_best14_day_incomplete"
	protectBest14CoverUnserved class = "protect_best14_cover_not_a_served_keep_row"
	// protectInventoryDerivedIdentity holds a key carrying a derived identity
	// that does not pass the inventory basis's own-NAS-row and best-14 gates. A
	// derived interval is inferred, not a catalog row, so it can place a key
	// inside a window its direct rows never name: nothing may delete that key on
	// an R2 or NAS survivor without the same gates a direct identity passes.
	protectInventoryDerivedIdentity class = "protect_inventory_derived_identity"
	// protectLineageUnproven holds an in-window old-generation joined output
	// whose --lineage row does not prove every source raw on the NAS. It is the
	// lineage class's own refusal: such a key never falls through to a delete.
	protectLineageUnproven class = "protect_window_20d_lineage_unproven"
)

func (c class) deletes() bool {
	switch c {
	case deleteRawOutsideWindow, deleteCollatedOutsideWindow, deleteWindowOnNAS, deleteDuplicateOfPageLink,
		deleteBest14RawStitched, deleteOldGenerationOnly, deleteWindow20dLineageOnNAS:
		return true
	}
	return false
}

type kind string

const (
	kindRaw      kind = "raw"
	kindCollated kind = "col"
	// kindDuplicate names a key whose bytes equal a live page key's (same
	// SHA-256 and size); Stream is the page row's, for the keep-everything check.
	kindDuplicate kind = "dup"
)

// releasable are the controller protections a later pass may lift, each only
// by name. nas_keep_20 is the controller's whole-window hold; lifting it
// requires live NAS evidence, so a window key goes only on fresh exact custody.
var releasable = map[string]bool{"nas_keep_20": true, "unresolved_best14_delivery_identity": true,
	"delivery_repairs_and_unresolved_stitch_provenance": true}

// evidence is the live NAS custody of one key: exact SHA-256/size match, when
// it was verified and when the NAS file last changed (0 when not reported).
type evidence struct {
	Match              bool
	Verified, NASMTime int64
}

// identity is one catalog row naming a key: a RAW clip or a collated output.
type identity struct {
	Kind       kind
	Stream     int64
	Start, End int64 // unix seconds; 0 when the catalog has no interval
	Size       int64
	OnNAS      bool // exact path, size and SHA-256 match on NAS connection 13
	Folder     string
	Derived    bool // from --derived-identities, not a direct catalog row
}

type window struct{ Start, End int64 } // [Start, End) unix seconds

// keep20LeadDays and keep14LenDays are the pinned policy's shape: the 20-day
// keep window opens three local days before the best-14 winner and the winner
// covers fourteen local days. The best-14 window is therefore the keep window's
// fourth through seventeenth local days.
const (
	keep20LeadDays = 3
	keep14LenDays  = 14
)

// best14WindowFromKeep20 derives one stream's best-14 local-day window from its
// pinned 20-day keep window. Every bound is a local midnight in the stream's
// zone, so the days are advanced there rather than by fixed seconds: a window
// crossing a DST change is not a whole number of UTC days.
func best14WindowFromKeep20(w window, loc *time.Location) window {
	s := time.Unix(w.Start, 0).In(loc)
	e := time.Unix(w.End, 0).In(loc)
	best := time.Date(s.Year(), s.Month(), s.Day()+keep20LeadDays, 0, 0, 0, 0, loc)
	last := time.Date(e.Year(), e.Month(), e.Day()-keep20LeadDays, 0, 0, 0, 0, loc)
	if !last.After(best) {
		last = best.AddDate(0, 0, keep14LenDays)
	}
	return window{best.Unix(), last.Unix()}
}

// streamLocation is the zone a stream's local days are computed in: the pinned
// policy's, or UTC for a stream the controller policy never named.
func (r *rules) streamLocation(stream int64) *time.Location {
	if loc, ok := r.Locations[stream]; ok && loc != nil {
		return loc
	}
	return time.UTC
}

// loadWindows resolves every pinned stream window's timezone and derives its
// best-14 local-day window from it. It runs only under the inventory basis: the
// complete-days file names local dates, so a stream whose zone the pinned policy
// cannot resolve has no local day this run may judge, and the run refuses rather
// than falling back to UTC and deciding on a day the ledger never meant.
func (r *rules) loadWindows() error {
	for stream, w := range r.Windows {
		name := strings.TrimSpace(r.WindowTZ[stream])
		if name == "" {
			return fmt.Errorf("stream %d: the pinned policy names no timezone, so no local best-14 day can be judged", stream)
		}
		loc, err := time.LoadLocation(name)
		if err != nil {
			return fmt.Errorf("stream %d: pinned timezone %q: %w", stream, name, err)
		}
		r.Locations[stream] = loc
		r.Best14[stream] = best14WindowFromKeep20(w, loc)
	}
	return nil
}

// inBest14Window reports whether any direct catalog identity of a key lies inside
// its stream's best-14 window. It is the gate every in-window candidate enters,
// whatever class the rules decided for it: a roster release, an ordinary keep-20
// delete and a covered best-14 raw all rest on the same two facts.
func (r *rules) inBest14Window(ids []identity) bool {
	if len(ids) == 0 || derivedOnly(ids) {
		return false
	}
	return r.inBest14WindowAll(ids)
}

// inBest14WindowAll is inBest14Window over every identity, derived ones
// included. A derived interval is inferred rather than a catalog row, so it may
// not lift a hold; but on the inventory basis it may not hide a best-14 claim
// either, so the admission gates ask this wider question.
func (r *rules) inBest14WindowAll(ids []identity) bool {
	for _, id := range ids {
		if id.Start <= 0 || id.End <= id.Start {
			continue
		}
		if w, ok := r.Best14[id.Stream]; ok && id.Start < w.End && id.End > w.Start {
			return true
		}
	}
	return false
}

// collationManifestPrefix holds collation manifests, which this class never touches.
const collationManifestPrefix = "joined/nightly-collation-v2/manifests"

// coverageRow is one owner row saying a non-KE best-14 raw key's bytes are
// inside a stitched output already stored in R2.
type coverageRow struct {
	OutputKey           string
	RawSize, OutputSize int64
}

type prefixRule struct {
	Prefix string
	Class  class
	Reason string
}

type keyRule struct {
	Class  class
	Reason string
	// WindowOnly marks a DB protection that holds a key only inside its
	// stream's 20-day window, or on a Keep Everything stream: a NAS copy or a
	// page link. Outside the window these do not hold.
	WindowOnly bool
}

// rules is every protection input. plan and delete load it from the same
// files and run the same decide, so delete re-proves each key before the wire.
type rules struct {
	Bucket    string
	Windows   map[int64]window
	KE        map[int64]bool
	KEFolders map[string]bool
	Keys      map[string]keyRule
	Prefixes  []prefixRule
	Closure   map[string]bool
	// ClosureInputs are the closure's window_output_input rows alone: the raw
	// inputs of in-window outputs. The output_window_input rows (in-window
	// outputs themselves) hold every class except the lineage basis, whose
	// whole proof is that those outputs' inputs are on the NAS.
	ClosureInputs map[string]bool
	Identities    map[string][]identity
	RecentFrom    int64 // objects modified at or after this instant are protected
	Released      map[string]bool
	Evidence      map[string]evidence // nil unless nas_keep_20 is released
	// Retired is --old-generation-keys keyed by R2 key with its listed size,
	// populated only under --retire-without-survivor old-generation. A key here
	// whose only hold is its page_link row is retired, not protected for it.
	Retired map[string]int64
	// Best14Coverage is the owner's --best14-coverage rows per raw key, and
	// OutputKeys every stitched output those rows name. Outputs records their
	// sizes in the listing being decided: the plan snapshot, or delete's fresh listing.
	Best14Coverage map[string][]coverageRow
	OutputKeys     map[string]bool
	Outputs        map[string]int64
	// NASBasis is --nas-survivor-basis: "" under the freshness rule, and
	// basisInventory under the owner's name-and-size proof. NASInventory holds
	// the --nas-keep20 rows by relative path and NASByKey by the managed R2 key
	// that path maps to; NASMutations holds every pinned NAS mutation instant by
	// relative path; RosterReleased is the pinned roster release list. All four
	// are loaded only under basisInventory.
	NASBasis       string
	NASInventory   map[string]nasReceipt
	NASByKey       map[string]nasReceipt
	NASMutations   map[string][]time.Time
	RosterReleased map[string]bool
	// WindowTZ is each stream's IANA timezone as the pinned controller policy
	// names it, and Locations the resolved location every local-day question is
	// judged in (UTC when the policy names none). Best14 is each stream's
	// best-14 local-day window, derived from that same pinned 20-day window:
	// the policy opens a keep window three local days before the best-14 winner
	// and runs twenty local days, so the best-14 window is its fourth through
	// seventeenth local days. All three are filled only under basisInventory.
	WindowTZ  map[int64]string
	Locations map[int64]*time.Location
	Best14    map[int64]window
	// Fresh is delete's listing taken right before the run, keyed like the
	// plan snapshot: a key whose size, ETag or mtime moved is skipped.
	Fresh map[string]object
	// Lineage is the pinned --lineage rows by output key: the source raws an
	// old-generation joined output was collated from, loaded only with the
	// inventory basis. It is the third keep-20 proof, for an output whose own
	// NAS row cannot exist.
	Lineage map[string]lineageRow
	// KECatalog is the catalogued clip census, built from the identities this run
	// loaded, so a planned KE unit can be measured against its own hour's clip
	// count instead of trusting the plan's proof_count. Nil when no identities
	// loaded, in which case the cardinality proof refuses.
	KECatalog *keCatalog
	// KEPlanKeys is the set of raw keys a pinned --ke-raw-cover-plan names. It is
	// nil unless the operator acknowledged the class, so a KE raw is never a
	// candidate for keRawCoverClass without both the acknowledgement and the
	// plan. It is candidacy only: admit re-proves every custody fact.
	KEPlanKeys map[string]bool
	// KEPlan is the loaded plan admit and the wire gate consult: the rows by raw
	// key and the covers they name. Nil means the class is off.
	KEPlan *keCoverPlan
}

type ruleFiles struct {
	identities, dbProtect, closure, controller, picks string
	derived, nasEvidence, release, recentFrom         string
	best14Coverage, served                            string
	keep                                              []string
	survivors, nasKeep20, best14Pins                  string
	candidateReceipts                                 string
	keepPrevious                                      string
	keepSources                                       string
	// refuseKeys are the live GSS delivery roster files: every key a live page
	// links, one per last TSV column. A candidate key named here is protected by
	// key alone, whatever other proof it carries.
	refuseKeys []string
	// refusePrevious is the roster as the previous run saw it; every key in it
	// must still be in --refuse-keys or in the pinned release set, so a key
	// leaves the roster only by explicit, serviced-cover-bound release.
	refusePrevious string
	// refuseRelease are the pinned one-key-per-line lists of roster keys the
	// owner explicitly released. Each is bound to a served generation's cover
	// and to no generation registry, and is checked again before every batch.
	refuseRelease []string
	// allowedPrefixes are the only key prefixes this run may delete under. They
	// are values, not a file, and are pinned into the summary like one.
	allowedPrefixes []string
	// lockReadback is the pinned JSON body of Cloudflare's GET bucket lock
	// response; the only source of the prefixes an R2 survivor may sit under.
	// lockBucket is the bucket that read-back was taken from, a pinned value.
	// Both may be empty only under unlockedAck.
	lockReadback, lockBucket string
	// unlockedAck is --unlocked-survivors-ack: the pinned acknowledgement that
	// the K deleter, not a bucket lock, is this run's primary guard.
	unlockedAck string
	// keRawCoverClass is --ke-raw-cover-class: the analysis acknowledgement that
	// makes a read-only plan report the KE raw cover class. keRawCoverPlan is the
	// pinned analysis plan it reads. Both are empty by default; the class is
	// planning only and delete refuses it regardless.
	keRawCoverClass  string
	keRawCoverPlan   string
	keRawCoverCatalog string
	// oldGenerationKeys are the pinned JSONL lists of keys only older GSS
	// generations reference: {key,size,generation}. A row here is the second,
	// alternative basis on which a roster key may be released.
	oldGenerationKeys []string
	// currentGenerations is --current-generations: exactly the live and rollback
	// generation ids. No old-generation row may name one of them.
	currentGenerations string
	// retireWithoutSurvivor is --retire-without-survivor; only "old-generation"
	// is accepted, and it lets an old-generation release carry no survivor.
	retireWithoutSurvivor string
	// nasSurvivorBasis is --nas-survivor-basis: only "inventory" is accepted, and
	// it replaces the --nas-max-age freshness rule with the pinned
	// --nas-mutations list and the --best14-complete-days gate.
	nasSurvivorBasis string
	// nasMutations is --nas-mutations: the operator's export of every NAS
	// delete, replace or quarantine receipt or permit for connection 13, as
	// relative_path, at (RFC3339). Required under the inventory basis.
	nasMutations string
	// best14CompleteDays is --best14-complete-days: stream_id, local_date
	// (YYYY-MM-DD) rows the live ledger says are complete. Required under the
	// inventory basis.
	best14CompleteDays string
	// lineage is --lineage: the pinned JSONL rows naming an old-generation
	// joined output's source raws, so the sources' NAS inventory rows can prove
	// a keep-20 delete for an output that is not itself on the NAS.
	lineage string
}

// oldGenerationBasis is the one value --retire-without-survivor accepts: the
// objects are retired, not duplicated, so no survivor row exists for them.
const oldGenerationBasis = "old-generation"

// oldGenerationRow is one --old-generation-keys row: a key an older GSS
// generation still references, the size it was listed at, and that generation's
// 32-hex id.
type oldGenerationRow struct {
	Key        string `json:"key"`
	Size       int64  `json:"size"`
	Generation string `json:"generation"`
}

// isGenerationID reports whether s is a 32-character lowercase hexadecimal
// generation id. Lowercase only, so a live or rollback id cannot slip past an
// exact comparison by changing case.
func isGenerationID(s string) bool {
	if len(s) != 32 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// retireOldGeneration reports whether the run carries the exact
// --retire-without-survivor old-generation acknowledgement, and refuses any
// other non-empty value.
func (f ruleFiles) retireOldGeneration() (bool, error) {
	if f.retireWithoutSurvivor == "" {
		return false, nil
	}
	if f.retireWithoutSurvivor != oldGenerationBasis {
		return false, fmt.Errorf("--retire-without-survivor %q is not %q", f.retireWithoutSurvivor, oldGenerationBasis)
	}
	return true, nil
}

// currentGenerationList parses --current-generations: exactly the two ids the
// live and rollback generations carry, or nothing when the flag is absent.
func (f ruleFiles) currentGenerationList() ([]string, error) {
	if strings.TrimSpace(f.currentGenerations) == "" {
		return nil, nil
	}
	var out []string
	for _, g := range strings.Split(f.currentGenerations, ",") {
		g = strings.TrimSpace(g)
		if !isGenerationID(g) {
			return nil, fmt.Errorf("--current-generations %q is not a 32-hex generation id", g)
		}
		out = append(out, g)
	}
	if len(out) != 2 {
		return nil, fmt.Errorf("--current-generations names %d generations, want exactly 2 (live,rollback)", len(out))
	}
	return out, nil
}

// oldGenerationInputs validates the old-generation release inputs as a set:
// the key lists, the exactly-two current generations, and the retire flag's
// dependency on both. It returns whether the retire acknowledgement is carried.
func (f ruleFiles) oldGenerationInputs() (bool, error) {
	retire, err := f.retireOldGeneration()
	if err != nil {
		return false, err
	}
	gens, err := f.currentGenerationList()
	if err != nil {
		return false, err
	}
	switch {
	case len(f.oldGenerationKeys) > 0 && len(gens) == 0:
		return false, errors.New("--current-generations is required with --old-generation-keys: name the live and rollback generation ids")
	case len(f.oldGenerationKeys) == 0 && len(gens) > 0:
		return false, errors.New("--current-generations is given with no --old-generation-keys")
	case retire && len(f.oldGenerationKeys) == 0:
		return false, errors.New("--retire-without-survivor requires --old-generation-keys and --current-generations")
	}
	return retire, nil
}

// loadOldGenerations parses every --old-generation-keys list from bytes in has
// already read once. Each row must name a key, a positive size and a 32-hex
// generation id, and a key may appear twice only at the same size. check, when
// given, judges each row (admission uses it to refuse a current generation).
func (f ruleFiles) loadOldGenerations(in *inputSet, check func(oldGenerationRow) error) (map[string]int64, int, error) {
	out, rows := map[string]int64{}, 0
	for _, path := range f.oldGenerationKeys {
		src, err := in.file(path)
		if err != nil {
			return nil, 0, err
		}
		if err := src.eachLine(func(line string) error {
			var row oldGenerationRow
			if err := json.Unmarshal([]byte(line), &row); err != nil {
				return err
			}
			if row.Key == "" {
				return errors.New("empty old-generation key")
			}
			if row.Size <= 0 {
				return fmt.Errorf("old-generation key %q: non-positive size %d", row.Key, row.Size)
			}
			if !isGenerationID(row.Generation) {
				return fmt.Errorf("old-generation key %q: generation %q is not 32 hex characters", row.Key, row.Generation)
			}
			if check != nil {
				if err := check(row); err != nil {
					return err
				}
			}
			if prior, ok := out[row.Key]; ok && prior != row.Size {
				return fmt.Errorf("old-generation key %q is listed at two sizes, %d and %d", row.Key, prior, row.Size)
			}
			out[row.Key] = row.Size
			rows++
			return nil
		}); err != nil {
			return nil, 0, err
		}
	}
	return out, rows, nil
}

// oldGenerationPins renders the parsed old-generation set as length-free values
// that digestOf pins unambiguously: each key with the one size it is listed at.
func oldGenerationPins(set map[string]int64) []string {
	out := make([]string, 0, len(set))
	for _, key := range sortedKeysOfInt64(set) {
		out = append(out, fmt.Sprintf("%s=%d", key, set[key]))
	}
	return out
}

// unlockedSurvivors reports whether the run carries the exact acknowledgement
// that admits an unlocked R2 survivor, and refuses any other non-empty value.
// An acknowledgement chosen at run time would be a different proof than the
// reviewed one, so only the constant is accepted.
func (f ruleFiles) unlockedSurvivors() (bool, error) {
	if f.unlockedAck == "" {
		return false, nil
	}
	if f.unlockedAck != unlockedSurvivorsAck {
		return false, fmt.Errorf("--unlocked-survivors-ack %q is not the accepted acknowledgement %q", f.unlockedAck, unlockedSurvivorsAck)
	}
	return true, nil
}

func (f *ruleFiles) register(fs *flag.FlagSet) {
	fs.StringVar(&f.identities, "identities", "", "catalog identities TSV (sql/identities.sql)")
	fs.StringVar(&f.dbProtect, "db-protect", "", "DB protect sets TSV (sql/protect.sql)")
	fs.StringVar(&f.closure, "closure", "", "20-day stitch input closure TSV (sql/closure.sql)")
	fs.StringVar(&f.controller, "controller-protect", "", "controller protect-for-nas-20day.jsonl; its stream_window rows carry each stream's pinned timezone, which the local best-14 days are computed in")
	fs.StringVar(&f.picks, "picks", "", "owner r2-picks.json")
	fs.StringVar(&f.recentFrom, "recent-from", "", "RFC3339: objects modified at or after this stay")
	fs.StringVar(&f.derived, "derived-identities", "", "optional identities derived for keys with no catalog row")
	fs.StringVar(&f.nasEvidence, "nas-evidence", "", "live NAS custody TSV for window keys; required with --release nas_keep_20")
	fs.StringVar(&f.release, "release", "", "comma-separated controller protections to lift: "+strings.Join(sortedKeys(releasable), ","))
	fs.StringVar(&f.served, "served", "", "optional: one key per line the live GSS generation serves; each is protect_live_site everywhere, never window-only")
	fs.StringVar(&f.best14Coverage, "best14-coverage", "", "optional TSV: raw_key,raw_size,output_key,output_size for non-KE best-14 raw inside a served, keep-held stitched R2 output")
	fs.Func("keep", "keep list JSONL (repeatable, at least one required): keys whose bytes must never leave R2", func(v string) error {
		if v == "" {
			return errors.New("empty --keep")
		}
		f.keep = append(f.keep, v)
		return nil
	})
	fs.StringVar(&f.survivors, "survivors", "", "survivor proof JSONL: one row per candidate key")
	fs.StringVar(&f.nasKeep20, "nas-keep20", "", "NAS SHA readback receipts JSONL (may be empty)")
	fs.StringVar(&f.best14Pins, "best14-pins", "", "opaque best-14 pins file; only its SHA-256 is read")
	fs.StringVar(&f.candidateReceipts, "candidate-receipts", "", "independent candidate receipts JSONL: {key,size,etag,sha256,source}; the only source of a candidate's SHA-256")
	fs.StringVar(&f.keepPrevious, "keep-previous", "", "the previous run's keep list; every key in it must still be in --keep with identical bytes")
	fs.StringVar(&f.keepSources, "keep-sources", "", "comma-separated sources --keep must each cover at least once, e.g. served,rollback,ke-cover")
	fs.Func("refuse-keys", "live GSS delivery roster TSV (repeatable, at least one required): the last tab-separated column of each non-empty line is an R2 key that must never be deleted", func(v string) error {
		if v == "" {
			return errors.New("empty --refuse-keys")
		}
		f.refuseKeys = append(f.refuseKeys, v)
		return nil
	})
	fs.StringVar(&f.refusePrevious, "refuse-previous", "", "the previous run's refuse roster; every key in it must still be in --refuse-keys or in --refuse-release, so the refuse set only grows except by explicit release")
	fs.Func("refuse-release", "pinned one-key-per-line list of roster keys the owner released (repeatable): each must be covered byte for byte by a served keep-list row and held by no keep-list row of its own, or the run refuses", func(v string) error {
		if v == "" {
			return errors.New("empty --refuse-release")
		}
		f.refuseRelease = append(f.refuseRelease, v)
		return nil
	})
	fs.StringVar(&f.lockReadback, "lock-readback", "", "JSON body of Cloudflare's GET bucket lock response, taken right before the run; only enabled rules with an Indefinite condition and a non-empty prefix admit an R2 survivor, and lock rules must not be modified during the run")
	fs.StringVar(&f.lockBucket, "lock-bucket", "", "bucket the --lock-readback was taken from; must equal the protect file's bucket and the store's bucket")
	fs.StringVar(&f.unlockedAck, "unlocked-survivors-ack", "", "only valid while every other R2 delete path is held and no GSS release, K write or lock change happens during the run; the only accepted value is "+unlockedSurvivorsAck+", which admits an unlocked survivor only for a K member whose source is served, rollback or ke-cover")
	fs.StringVar(&f.keRawCoverClass, "ke-raw-cover-class", "", "planning only: the only accepted value is \""+keRawCoverAnalysisAck+"\", which makes a read-only plan report the KE raw cover class for review. It never enables execution: delete refuses any manifest naming the class")
	fs.StringVar(&f.keRawCoverPlan, "ke-raw-cover-plan", "", "pinned KE raw cover analysis plan JSONL: one row per hour, naming its complete ordered parts, each part's exact output identity and its ordered original membership")
	fs.StringVar(&f.keRawCoverCatalog, "ke-catalog", "", "pinned catalogue the analysis binds to: one row per recording/hour with its complete ordered clip membership (key,size,sha256)")
	fs.Func("old-generation-keys", "JSONL of keys only older GSS generations reference (repeatable): {key,size,generation}; requires --current-generations, and is the second basis on which a roster key may be released", func(v string) error {
		if v == "" {
			return errors.New("empty --old-generation-keys")
		}
		f.oldGenerationKeys = append(f.oldGenerationKeys, v)
		return nil
	})
	fs.StringVar(&f.currentGenerations, "current-generations", "", "the live and rollback GSS generation ids, comma-separated, exactly two; required with --old-generation-keys and refused in any old-generation row")
	fs.StringVar(&f.retireWithoutSurvivor, "retire-without-survivor", "", "only \""+oldGenerationBasis+"\": let an old-generation release delete a roster key that has no survivor row, because the object is retired rather than duplicated")
	fs.StringVar(&f.nasSurvivorBasis, "nas-survivor-basis", "", "only \""+basisInventory+"\": accept a NAS inventory row's exact relative path and size as the NAS survivor evidence, replacing --nas-max-age with the pinned --nas-mutations list")
	fs.StringVar(&f.nasMutations, "nas-mutations", "", "TSV relative_path,at (RFC3339) of every NAS delete, replace or quarantine receipt or permit for connection 13; required with --nas-survivor-basis inventory")
	fs.StringVar(&f.best14CompleteDays, "best14-complete-days", "", "TSV stream_id,local_date (YYYY-MM-DD) the live ledger says are complete; required with --nas-survivor-basis inventory")
	fs.StringVar(&f.lineage, "lineage", "", "optional JSONL: {key,size,sources:[{key,size}]} naming an old-generation joined output's source raws, so their nas-keep20 rows prove the output's keep-20 delete")
	fs.Func("allowed-prefix", "delete-generating key prefix (repeatable, at least one required)", func(v string) error {
		if v == "" {
			return errors.New("empty --allowed-prefix")
		}
		f.allowedPrefixes = append(f.allowedPrefixes, v)
		return nil
	})
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// sortedKeysOfInt64 returns a map's keys in a stable order.
func sortedKeysOfInt64(m map[string]int64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// digests are the SHA-256 of every rule file and pinned value, keyed as
// summary.json records them. Every digest comes from the same in-memory bytes
// the rules are parsed from.
func (f ruleFiles) digests(in *inputSet) (map[string]string, error) {
	return f.digestsWith(func(p string) (string, error) { return in.sha256(p) })
}

// digestsWith is digests over an arbitrary hash source: the run's own snapshot
// for the reviewed plan, or a fresh read of each path for a batch boundary that
// must see the files as they are now.
func (f ruleFiles) digestsWith(hash func(string) (string, error)) (map[string]string, error) {
	out := map[string]string{}
	files := map[string]string{"identities": f.identities, "db_protect": f.dbProtect, "closure": f.closure,
		"controller_protect": f.controller, "picks": f.picks, "derived_identities": f.derived, "nas_evidence": f.nasEvidence,
		"best14_coverage": f.best14Coverage, "served": f.served, "survivors": f.survivors,
		"nas_keep20": f.nasKeep20, "best14_pins": f.best14Pins, "candidate_receipts": f.candidateReceipts,
		"keep_previous": f.keepPrevious, "lock_readback": f.lockReadback, "refuse_previous": f.refusePrevious,
		"nas_mutations": f.nasMutations, "best14_complete_days": f.best14CompleteDays, "lineage": f.lineage,
		"ke_raw_cover_plan": f.keRawCoverPlan, "ke_catalog": f.keRawCoverCatalog}
	for name, p := range files {
		if p == "" {
			continue
		}
		sum, err := hash(p)
		if err != nil {
			return nil, err
		}
		out[name] = sum
	}
	for i, p := range f.keep {
		sum, err := hash(p)
		if err != nil {
			return nil, err
		}
		out[fmt.Sprintf("keep_%d", i+1)] = sum
	}
	// The live delivery roster is an input like any other: each file's digest
	// is pinned, and the previous roster's, so a batch can see the set grow or
	// shrink before it writes.
	for i, p := range f.refuseKeys {
		sum, err := hash(p)
		if err != nil {
			return nil, err
		}
		out[fmt.Sprintf("refuse_%d", i+1)] = sum
	}
	// The explicit release list is a pinned input too: the keys that may leave
	// the roster are exactly the ones the reviewed plan named.
	for i, p := range f.refuseRelease {
		sum, err := hash(p)
		if err != nil {
			return nil, err
		}
		out[fmt.Sprintf("refuse_release_%d", i+1)] = sum
	}
	// The old-generation release lists are pinned like the roster itself: the
	// keys that may leave on that basis are exactly the ones the plan named.
	for i, p := range f.oldGenerationKeys {
		sum, err := hash(p)
		if err != nil {
			return nil, err
		}
		out[fmt.Sprintf("old_generation_%d", i+1)] = sum
	}
	// The allowed prefixes and required keep sources are values on the command
	// line, pinned so a rerun cannot widen either without a fresh review. They
	// are pinned as the parsed list the loader itself validates and the ledger
	// header records, never a raw string.
	if len(f.allowedPrefixes) > 0 {
		out["allowed_prefixes"] = digestOf(f.allowedPrefixes)
	}
	if f.lockBucket != "" {
		out["lock_bucket"] = digestOf([]string{f.lockBucket})
	}
	// The unlocked-mode acknowledgement is pinned like a value on the command
	// line: a plan taken without it and a delete taken with it are two different
	// proofs, so neither may stand in for the other.
	if f.unlockedAck != "" {
		out["unlocked_ack"] = digestOf([]string{f.unlockedAck})
	}
	if len(f.keepSourcesList()) > 0 {
		out["keep_sources"] = digestOf(f.keepSourcesList())
	}
	// The current generation ids are a value on the command line and are pinned
	// as the parsed list, so a run cannot quietly widen which generations count
	// as live or rollback. The retire acknowledgement is pinned the same way.
	if gens, err := f.currentGenerationList(); err != nil {
		return nil, err
	} else if len(gens) > 0 {
		out["current_generations"] = digestOf(gens)
	}
	if f.retireWithoutSurvivor != "" {
		out["retire_without_survivor"] = digestOf([]string{f.retireWithoutSurvivor})
	}
	// The NAS survivor basis is pinned like the acknowledgement: a plan taken
	// under the freshness rule and one taken under the inventory basis are two
	// different proofs of the same manifest.
	if f.nasSurvivorBasis != "" {
		out["nas_survivor_basis"] = digestOf([]string{f.nasSurvivorBasis})
	}
	return out, nil
}

func (f ruleFiles) load() (*rules, error) { return f.loadWith(newInputSet()) }

// loadWithKECover loads the rules with the pinned KE raw cover analysis plan's
// keys, so a read-only plan can report the class. The plan itself lives on the
// admission; only its key set is needed to classify. Delete never uses this to
// execute: it refuses the class outright.
func (f ruleFiles) loadWithKECover(in *inputSet, adm *admission) (*rules, error) {
	r, err := f.loadWith(in)
	if err != nil {
		return nil, err
	}
	if adm != nil && adm.keCoverAnalysisEnabled() {
		r.KEPlanKeys = adm.kePlanKeys
		r.KECatalog = adm.keCatalog
	}
	return r, nil
}

// loadWith parses every rule file from bytes already read by in, never from a
// second read of the path.
func (f ruleFiles) loadWith(in *inputSet) (*rules, error) {
	for name, v := range map[string]string{"identities": f.identities, "db-protect": f.dbProtect, "closure": f.closure, "controller-protect": f.controller, "picks": f.picks, "recent-from": f.recentFrom} {
		if v == "" {
			return nil, fmt.Errorf("--%s is required", name)
		}
	}
	recent, err := time.Parse(time.RFC3339, f.recentFrom)
	if err != nil {
		return nil, fmt.Errorf("--recent-from: %w", err)
	}
	r := &rules{Windows: map[int64]window{}, KE: map[int64]bool{}, KEFolders: map[string]bool{}, Keys: map[string]keyRule{},
		Closure: map[string]bool{}, ClosureInputs: map[string]bool{}, Identities: map[string][]identity{}, RecentFrom: recent.Unix(), Released: map[string]bool{},
		WindowTZ: map[int64]string{}, Locations: map[int64]*time.Location{}, Best14: map[int64]window{}}
	for _, name := range strings.Split(f.release, ",") {
		if name == "" {
			continue
		}
		if !releasable[name] {
			return nil, fmt.Errorf("--release %q is not a releasable controller protection", name)
		}
		r.Released[name] = true
	}
	if r.Released["nas_keep_20"] != (f.nasEvidence != "") {
		return nil, errors.New("--release nas_keep_20 and --nas-evidence go together")
	}
	if f.nasEvidence != "" {
		r.Evidence = map[string]evidence{}
		src, err := in.file(f.nasEvidence)
		if err != nil {
			return nil, err
		}
		if err := r.loadEvidence(src); err != nil {
			return nil, err
		}
	}
	controller, err := in.file(f.controller)
	if err != nil {
		return nil, err
	}
	if err := r.loadController(controller); err != nil {
		return nil, err
	}
	picks, err := in.file(f.picks)
	if err != nil {
		return nil, err
	}
	if err := r.loadPicks(picks); err != nil {
		return nil, err
	}
	dbProtect, err := in.file(f.dbProtect)
	if err != nil {
		return nil, err
	}
	if err := r.loadDBProtect(dbProtect); err != nil {
		return nil, err
	}
	if served, err := in.optional(f.served); err != nil {
		return nil, err
	} else if f.served != "" {
		if err := served.eachLine(func(key string) error {
			if strings.TrimSpace(key) != key || strings.Contains(key, "\t") {
				return fmt.Errorf("bad served key %q", key)
			}
			r.addKey(key, keyRule{protectLiveSite, "served:gss_generation", false})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	closure, err := in.file(f.closure)
	if err != nil {
		return nil, err
	}
	if err := closure.eachTSV(2, func(c []string) error {
		switch c[0] {
		case "window_output_input":
			r.ClosureInputs[c[1]] = true
		case "output_window_input":
		default:
			return fmt.Errorf("unknown closure row kind %q", c[0])
		}
		r.Closure[c[1]] = true
		return nil
	}); err != nil {
		return nil, err
	}
	if err := r.loadIdentities(in, f.identities, f.derived); err != nil {
		return nil, err
	}
	if err := r.loadCoverage(in, f.best14Coverage); err != nil {
		return nil, err
	}
	if len(r.Windows) == 0 || len(r.KE) == 0 || len(r.Identities) == 0 {
		return nil, errors.New("rules are empty: windows, keep-everything streams and identities are all required")
	}
	// The NAS survivor basis decides how a window key's NAS copy is judged, so
	// it is loaded with the rules: every later decision sees the same parsed
	// rows, and a plan and its delete never judge from different proofs.
	if r.NASBasis, err = f.nasBasis(); err != nil {
		return nil, err
	}
	if r.NASBasis == basisInventory {
		// The complete-days file is in local days, so every stream the basis
		// judges needs its pinned timezone: a local day computed in the wrong
		// zone would admit a raw on a day the ledger never called complete.
		if err := r.loadWindows(); err != nil {
			return nil, err
		}
		// The inventory proof is name and size; the SHA evidence path is a
		// different proof of the same window, so carrying both would leave the
		// run resting on whichever branch decided first.
		if f.nasEvidence != "" {
			return nil, errors.New("--nas-survivor-basis inventory and --nas-evidence are two different window proofs; carry one")
		}
		if err := r.loadNASInventory(in, f); err != nil {
			return nil, err
		}
		// The lineage rows are the third keep-20 proof and rest on the same
		// inventory rows, so they are loaded with them.
		if err := r.loadLineage(in, f.lineage); err != nil {
			return nil, err
		}
	} else if f.lineage != "" {
		// The lineage rows prove their sources against the inventory rows the
		// basis loads. Without that basis there is nothing to prove them with, so
		// the run refuses rather than carrying an unused pin.
		return nil, errors.New("--lineage requires --nas-survivor-basis inventory")
	}
	// The old-generation retirement basis changes what a roster-only hold means,
	// so it is loaded here too: r.Retired is nil unless the acknowledgement is
	// carried, and every later decision sees the same parsed set.
	retire, err := f.oldGenerationInputs()
	if err != nil {
		return nil, err
	}
	if retire {
		gens, err := f.currentGenerationList()
		if err != nil {
			return nil, err
		}
		current := map[string]bool{}
		for _, g := range gens {
			current[g] = true
		}
		set, _, err := f.loadOldGenerations(in, func(row oldGenerationRow) error {
			if current[row.Generation] {
				return fmt.Errorf("old-generation key %q names generation %s, which is live or rollback", row.Key, row.Generation)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		r.Retired = set
	}
	return r, nil
}

// controllerReason maps the controller's literal key and prefix reasons to a
// class. An unknown reason is an error, never a silent default.
func controllerClass(reason string) (class, error) {
	switch reason {
	case "keep_everything_stream", "owner_keep_everything":
		return protectKeepEverything, nil
	case "live_delivery_page", "live_delivery_registry_assets_and_tickets", "public_route_objects":
		return protectLiveSite, nil
	case "live_stitch_input", "outstanding_nas_copy":
		return protectNASPipeline, nil
	case "delivery_repairs_and_unresolved_stitch_provenance", "stitch_tools", "unresolved_best14_delivery_identity",
		"stitch_staging_and_provenance", "active_or_unresolved_stitch_stage":
		return protectUnclassified, nil
	}
	return "", fmt.Errorf("unknown controller reason %q", reason)
}

func (r *rules) loadController(src sourceFile) error {
	meta := false
	return src.eachLine(func(line string) error {
		var row struct {
			Type     string   `json:"type"`
			Bucket   string   `json:"bucket"`
			StreamID int64    `json:"stream_id"`
			Start    string   `json:"start_utc"`
			End      string   `json:"end_utc_exclusive"`
			Timezone string   `json:"timezone"`
			Key      string   `json:"key"`
			Prefix   string   `json:"prefix"`
			Reasons  []string `json:"reasons"`
			KEIDs    []int64  `json:"keep_everything_stream_ids"`
			Unmapped string   `json:"unmapped"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		switch row.Type {
		case "meta":
			if row.Unmapped != "protect" || row.Bucket == "" {
				return errors.New("controller meta must name a bucket and protect unmapped keys")
			}
			meta, r.Bucket = true, row.Bucket
			for _, id := range row.KEIDs {
				r.KE[id] = true
			}
		case "keep_everything_stream":
			r.KE[row.StreamID] = true
		case "stream_window":
			s, err := time.Parse(time.RFC3339, row.Start)
			if err != nil {
				return err
			}
			e, err := time.Parse(time.RFC3339, row.End)
			if err != nil || !e.After(s) {
				return fmt.Errorf("stream %d: invalid window", row.StreamID)
			}
			r.Windows[row.StreamID] = window{s.Unix(), e.Unix()}
			// A stream window's local days are what the best-14 gate and the
			// complete-days file speak in, so the pinned policy's timezone is
			// kept with it. It is resolved where it is used: the inventory basis
			// refuses a stream whose zone the policy does not name.
			r.WindowTZ[row.StreamID] = strings.TrimSpace(row.Timezone)
		case "key", "prefix":
			if row.Bucket != r.Bucket || !meta || len(row.Reasons) == 0 {
				return errors.New("controller key/prefix row before meta, without reasons or for another bucket")
			}
			c, err := controllerClass(row.Reasons[0])
			if err != nil {
				return err
			}
			if len(row.Reasons) == 1 && r.Released[row.Reasons[0]] {
				return nil
			}
			if row.Type == "key" {
				r.addKey(row.Key, keyRule{c, "controller:" + row.Reasons[0], false})
			} else {
				r.Prefixes = append(r.Prefixes, prefixRule{row.Prefix, c, "controller:" + row.Reasons[0]})
			}
		default:
			return fmt.Errorf("unknown controller row type %q", row.Type)
		}
		return nil
	})
}

func (r *rules) loadPicks(src sourceFile) error {
	raw := src.data
	var doc struct {
		Choices map[string]struct {
			Choice string `json:"choice"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return err
	}
	for id, p := range doc.Choices {
		n, err := strconv.ParseInt(id, 10, 64)
		if err != nil {
			return err
		}
		switch p.Choice {
		case "all":
			r.KE[n] = true
		case "none":
		default:
			return fmt.Errorf("stream %d: choice %q is not none or all", n, p.Choice)
		}
	}
	return nil
}

// windowOnlyReasons are the DB sets whose hold is only about a NAS copy or a
// page link: they protect a key only while it is Keep Everything or inside its
// stream's 20-day window. nas_incident also pins R2 retirement, so it always holds.
var windowOnlyReasons = map[string]bool{"page_link": true, "nas_copy_pending": true}

// addKey records one protection for a key. A key may carry several reasons;
// any reason that holds outside the window keeps it protected, and its class
// and reason are the ones reported.
func (r *rules) addKey(key string, k keyRule) {
	if prev, ok := r.Keys[key]; ok && !prev.WindowOnly && k.WindowOnly {
		return
	}
	r.Keys[key] = k
}

func (r *rules) loadDBProtect(src sourceFile) error {
	return src.eachTSV(2, func(c []string) error {
		switch c[0] {
		case "page_link", "stitch_input_hold", "nas_copy_pending", "nas_restore_pending", "nas_incident":
			cl := protectNASPipeline
			if c[0] == "page_link" {
				cl = protectLiveSite
			}
			r.addKey(c[1], keyRule{cl, "db:" + c[0], windowOnlyReasons[c[0]]})
		case "owner_keep_prefix":
			r.Prefixes = append(r.Prefixes, prefixRule{c[1], protectKeepEverything, "db:" + c[0]})
		case "nas_cleanup_hold", "page_exempt":
			// NAS-side cleanup holds and owner page exemptions never widen what
			// leaves R2: outside the window the owner's rule deletes, inside it
			// the window already protects.
		default:
			return fmt.Errorf("unknown db protect set %q", c[0])
		}
		return nil
	})
}

func (r *rules) loadEvidence(src sourceFile) error {
	return src.eachTSV(6, func(c []string) error {
		var e evidence
		switch c[2] {
		case "t":
			e.Match = true
		case "f":
		default:
			return fmt.Errorf("bad evidence flag %q", c[2])
		}
		var err error
		if e.Verified, err = strconv.ParseInt(c[3], 10, 64); err != nil {
			return err
		}
		if e.NASMTime, err = strconv.ParseInt(c[4], 10, 64); err != nil {
			return err
		}
		if prior, seen := r.Evidence[c[1]]; seen { // every row for a key must hold
			e.Match = e.Match && prior.Match
			e.Verified, e.NASMTime = min(e.Verified, prior.Verified), max(e.NASMTime, prior.NASMTime)
		}
		r.Evidence[c[1]] = e
		return nil
	})
}

func (r *rules) loadIdentities(in *inputSet, catalog, derived string) error {
	for _, f := range []struct {
		path    string
		derived bool
	}{{catalog, false}, {derived, true}} {
		src, err := in.optional(f.path)
		if err != nil {
			return err
		}
		if f.path == "" {
			continue
		}
		if err := r.loadIdentityFile(src, f.derived); err != nil {
			return err
		}
	}
	for _, ids := range r.Identities {
		for _, id := range ids {
			if r.KE[id.Stream] && id.Folder != "" && id.Folder != genericFolder {
				r.KEFolders[id.Folder] = true
			}
		}
	}
	return nil
}

func (r *rules) loadIdentityFile(src sourceFile, derived bool) error {
	return src.eachTSV(10, func(c []string) error {
		id := identity{Derived: derived}
		switch kind(c[0]) {
		case kindRaw, kindCollated, kindDuplicate:
			id.Kind = kind(c[0])
		default:
			return fmt.Errorf("unknown identity kind %q", c[0])
		}
		var err error
		ints := []*int64{&id.Stream, &id.Start, &id.End, &id.Size}
		for i, p := range ints {
			if *p, err = strconv.ParseInt(c[2+i], 10, 64); err != nil {
				return err
			}
		}
		switch c[6] {
		case "t":
			id.OnNAS = true
		case "f":
		default:
			return fmt.Errorf("bad NAS flag %q", c[6])
		}
		id.Folder = c[8]
		if id.Kind == kindRaw {
			id.Folder = plazaFolder(c[1])
		} else if id.Folder == genericFolder {
			id.Folder = "" // shared by every stoarama_v1 recording; the stream decides
		}
		r.Identities[c[1]] = append(r.Identities[c[1]], id)
		return nil
	})
}

// coveredDelete reports the covering output when a raw key may go on the
// owner's coverage rows: every identity is a direct catalog raw clip at the
// listed size, the listed size matches a row whose output is in this same
// listing at the recorded size, and nothing protects the key: no key or prefix
// protection of any reason, not a recent write. The window stitch closure is
// every source of an output overlapping a window, which is what a coverage row
// proves, so it never holds a covered raw.
func (r *rules) coveredDelete(o object, ids []identity, rows []coverageRow) (string, bool) {
	if len(rows) == 0 || len(ids) == 0 || strings.HasPrefix(o.Key, collationManifestPrefix) || r.OutputKeys[o.Key] {
		return "", false
	}
	for _, id := range ids {
		if id.Kind != kindRaw || id.Derived || id.Size != o.Size {
			return "", false
		}
	}
	if _, ok := r.Keys[o.Key]; ok || o.MTime >= r.RecentFrom {
		return "", false
	}
	for _, p := range r.Prefixes {
		if strings.HasPrefix(o.Key, p.Prefix) {
			return "", false
		}
	}
	for _, c := range rows {
		if c.RawSize == o.Size && r.Outputs[c.OutputKey] == c.OutputSize {
			return c.OutputKey, true
		}
	}
	return "", false
}

// loadCoverage reads the owner's --best14-coverage raw_key,raw_size,output_key,output_size TSV (path may be "").
// A malformed row, empty key, non-positive size, manifest key, duplicate
// (raw, output) pair, or raw that is also a coverage output refuses the run.
func (r *rules) loadCoverage(in *inputSet, path string) error {
	r.Best14Coverage, r.OutputKeys, r.Outputs = map[string][]coverageRow{}, map[string]bool{}, map[string]int64{}
	if path == "" {
		return nil
	}
	src, err := in.file(path)
	if err != nil {
		return err
	}
	seen := map[[2]string]bool{}
	if err := src.eachTSV(4, func(c []string) error {
		if c[0] == "" || c[2] == "" {
			return errors.New("empty raw or output key")
		}
		rawSize, err := strconv.ParseInt(c[1], 10, 64)
		if err != nil {
			return fmt.Errorf("raw_size: %w", err)
		}
		outSize, err := strconv.ParseInt(c[3], 10, 64)
		if err != nil {
			return fmt.Errorf("output_size: %w", err)
		}
		if rawSize <= 0 || outSize <= 0 {
			return fmt.Errorf("non-positive size %d,%d", rawSize, outSize)
		}
		if strings.HasPrefix(c[2], collationManifestPrefix) || strings.HasPrefix(c[0], collationManifestPrefix) {
			return fmt.Errorf("manifest key %q never covers or is covered", c[0])
		}
		pair := [2]string{c[0], c[2]}
		if seen[pair] {
			return fmt.Errorf("duplicate coverage row %s -> %s", c[0], c[2])
		}
		seen[pair] = true
		r.OutputKeys[c[2]] = true
		r.Best14Coverage[c[0]] = append(r.Best14Coverage[c[0]], coverageRow{c[2], rawSize, outSize})
		return nil
	}); err != nil {
		return err
	}
	for raw := range r.Best14Coverage {
		if r.OutputKeys[raw] {
			return fmt.Errorf("raw key %q is itself a coverage output", raw)
		}
	}
	return nil
}

// mapped reports whether every identity names a stream with a 20-day window
// and has a catalog interval: the facts decide needs to place a key at all.
func (r *rules) mapped(ids []identity) bool {
	for _, id := range ids {
		if _, ok := r.Windows[id.Stream]; !ok || id.Start <= 0 || id.End <= id.Start {
			return false
		}
	}
	return true
}

// keyProtection reports the class and reason a key row (DB protect or
// controller) gives this object. A window-only row - a NAS copy or a page link -
// holds only a Keep Everything key or one that overlaps
// its stream's 20-day window; outside both, the owner's rule deletes.
func (r *rules) keyProtection(o object, ids []identity) (class, string, bool) {
	k, ok := r.Keys[o.Key]
	if !ok {
		return "", "", false
	}
	if !k.WindowOnly || len(ids) == 0 || derivedOnly(ids) || r.keepEverything(o.Key, ids) != "" || r.overlapsWindow(ids) {
		// A key with no direct catalog identity keeps today's behaviour: a
		// derived identity never lifts a hold, so the row still protects it.
		return k.Class, k.Reason, true
	}
	return "", "", false
}

// derivedOnly reports whether any identity of the key is derived rather than
// a direct catalog row.
func derivedOnly(ids []identity) bool {
	for _, id := range ids {
		if id.Derived {
			return true
		}
	}
	return false
}

// overlapsWindow reports whether a catalog identity of the key overlaps its
// stream's 20-day window.
func (r *rules) overlapsWindow(ids []identity) bool {
	for _, id := range ids {
		if w, ok := r.Windows[id.Stream]; ok && id.Start > 0 && id.End > id.Start && id.Start < w.End && id.End > w.Start {
			return true
		}
	}
	return false
}

// keApplicableProtections is every protection a KE candidate must still pass
// before the analysis may report it. It is the same set the ordinary path applies
// after the KE and window questions: the key's own protection, the stitch
// closure, and a recent write. A key that any of them holds stays protected, so a
// KE raw in the closure - the sources of an in-window stitched output - or one
// written recently never reaches the analysis.
func (r *rules) keApplicableProtections(o object, ids []identity) (class, string, bool) {
	if c, reason, held := r.keyProtection(o, ids); held {
		return c, reason, true
	}
	if r.Closure[o.Key] {
		return protectStitchClosure, "ke_raw_in_stitch_closure", true
	}
	if o.MTime >= r.RecentFrom {
		return protectRecentWrite, "ke_raw_recent_write", true
	}
	return "", "", false
}

// keepEverything names why a key is Keep Everything, "" when it is not.
func (r *rules) keepEverything(key string, ids []identity) string {
	if r.KEFolders[plazaFolder(key)] {
		return "keep_everything_folder_in_key"
	}
	for _, id := range ids {
		if r.KE[id.Stream] {
			return "keep_everything_stream"
		}
		if r.KEFolders[id.Folder] {
			return "keep_everything_folder"
		}
	}
	return ""
}

// decide classifies one listed object. The order fixes the reported reason;
// any protection wins over deletion. Under the inventory basis every delete
// class is re-proved by inventoryWindowGate first, whichever branch below named
// it, so no class - the covered best-14 one included - can leave R2 without the
// keep-20 facts that proof rests on.
func (r *rules) decide(o object) (class, string) {
	c, reason := r.decideClass(o)
	// The lineage class stands on its sources' NAS rows, not on an own row the
	// output cannot have; its proof is re-run by admission and by the batch
	// boundary instead, exactly as the old-generation retirement's is.
	if c.deletes() && c != deleteWindow20dLineageOnNAS {
		if gc, greason, held := r.inventoryWindowGate(o, r.Identities[o.Key]); held {
			return gc, greason
		}
	}
	return c, reason
}

// decideClass is decide's classification, without the inventory basis's final
// delete gate.
func (r *rules) decideClass(o object) (class, string) {
	for _, p := range r.Prefixes {
		if strings.HasPrefix(o.Key, p.Prefix) {
			return p.Class, p.Reason
		}
	}
	ids := r.Identities[o.Key]
	// A db page_link row restates the live delivery roster: the same page links,
	// recorded in the DB. Under the old-generation retirement acknowledgement a
	// key the pinned old-generation list names loses that one hold, and only
	// that one: Keep Everything, the 20-day window, the stitch closure, the
	// served generation list and a recent write still protect it.
	rosterOnly := r.retiredRosterHold(o.Key)
	// The third release basis: a key whose only rule hold is the roster page_link
	// and that the pinned release list releases on the inventory basis. Only that
	// one hold lifts; every other protection below still applies.
	rosterReleased := r.inventoryRosterRelease(o, ids)
	if k, ok := r.Keys[o.Key]; ok && k.Class == protectLiveSite {
		if c, reason, held := r.keyProtection(o, ids); held && !rosterOnly && !rosterReleased {
			return c, reason
		}
	}
	keReason := r.keepEverything(o.Key, ids)
	if keReason != "" {
		// The KE holds that are not this analysis run FIRST, in the same order every
		// other key gets them: a key that is its own K row, a live roster key, an
		// unreadable-but-pinned key, the stitch closure and a recent write all
		// protect a KE raw exactly as they protect anything else. Only a key that
		// survives all of them can be analysed, and only when the operator pinned
		// both the acknowledgement and a reviewed plan, and only when the KE
		// determination comes from the raw's OWN stream identities (a key held only
		// by a KE folder's name is ambiguous, so it stays KE).
		if !r.KEPlanKeys[o.Key] || !r.keByOwnStream(ids) {
			return protectKeepEverything, keReason
		}
		if c, reason, held := r.keApplicableProtections(o, ids); held {
			return c, reason
		}
		return keRawCoverClass, "ke_cover_plan_names_raw_planning_only:" + topPrefix(o.Key)
	}
	// A non-KE best-14 raw whose bytes serve on the public GSS page inside a
	// stitched output goes from R2 even inside its 20-day window; the window
	// keeps the NAS copy, not the R2 one. Every key protection still wins, and
	// decide's inventory gate re-proves the keep-20 facts for this class too: a
	// coverage row names a copy of the bytes, not a licence to skip the own-row
	// and staleness facts every other window delete rests on.
	if out, ok := r.coveredDelete(o, ids, r.Best14Coverage[o.Key]); ok && r.mapped(ids) {
		return deleteBest14RawStitched, "covered_by:" + topPrefix(out)
	}
	if len(ids) == 0 {
		return protectUnclassified, "no_catalog_identity:" + topPrefix(o.Key)
	}
	if ids[0].Kind == kindDuplicate {
		for _, id := range ids {
			if id.Kind != kindDuplicate || id.Size != o.Size {
				return protectUnclassified, "duplicate_identity_mismatch"
			}
		}
		// A duplicate of a live page key is never the old-generation case: the
		// live page still links those bytes under its own key.
		if k, ok := r.Keys[o.Key]; ok {
			return k.Class, k.Reason
		}
		if o.MTime >= r.RecentFrom {
			return protectRecentWrite, string(kindDuplicate)
		}
		return deleteDuplicateOfPageLink, "same_sha256_and_size_as_page_key:" + topPrefix(o.Key)
	}
	inWindow, allOnNAS := false, true
	for _, id := range ids {
		if id.Kind != ids[0].Kind {
			return protectUnclassified, "mixed_identity_kinds"
		}
		w, ok := r.Windows[id.Stream]
		if !ok {
			return protectUnclassified, "stream_without_20d_window"
		}
		if id.Start <= 0 || id.End <= id.Start {
			return protectUnclassified, "missing_interval"
		}
		if id.Size != o.Size {
			return protectUnclassified, "catalog_size_differs_from_listing"
		}
		if id.Start < w.End && id.End > w.Start {
			inWindow = true
			allOnNAS = allOnNAS && id.OnNAS
		}
	}
	if inWindow && r.Evidence != nil {
		return r.decideWindowOnEvidence(o, ids[0].Kind, allOnNAS)
	}
	if inWindow && r.NASBasis == basisInventory {
		// The lineage proof comes first: an old-generation joined output is not
		// on the NAS itself, so its own row can never exist and only its source
		// raws' rows can release it.
		if c, reason, ok := r.decideWindowOnLineage(o, ids); ok {
			return c, reason
		}
		if c, reason, ok := r.decideWindowOnInventory(o, ids[0].Kind, ids); ok {
			return c, reason
		}
	}
	if inWindow && allOnNAS {
		return protectWindowOnNAS, string(ids[0].Kind)
	}
	if inWindow {
		return protectWindowNotOnNAS, string(ids[0].Kind)
	}
	if r.Closure[o.Key] {
		return protectStitchClosure, string(ids[0].Kind)
	}
	if c, reason, held := r.keyProtection(o, ids); held && !rosterOnly {
		return c, reason
	}
	if o.MTime >= r.RecentFrom {
		return protectRecentWrite, string(ids[0].Kind)
	}
	if rosterReleased {
		return deleteWindowOnNAS, keep20RosterReleasedReason + topPrefix(o.Key)
	}
	if rosterOnly {
		return deleteOldGenerationOnly, "retired_old_generation:" + topPrefix(o.Key)
	}
	if ids[0].Kind == kindRaw {
		return deleteRawOutsideWindow, "outside_20d_window:" + topPrefix(o.Key)
	}
	return deleteCollatedOutsideWindow, "outside_20d_window:" + topPrefix(o.Key)
}

// retiredRosterHold reports whether key is the old-generation case: the run
// carries the retire acknowledgement, the pinned old-generation list names the
// key, and a page_link row is what would otherwise hold it.
func (r *rules) retiredRosterHold(key string) bool {
	if r.Retired == nil {
		return false
	}
	if _, ok := r.Retired[key]; !ok {
		return false
	}
	k, ok := r.Keys[key]
	return ok && k.Reason == "db:page_link"
}

// decideWindowOnEvidence judges a 20-day key once the controller's window
// hold is lifted: it goes only on live exact NAS custody verified after both
// the NAS file and the R2 object last changed. Keep-20 stitching runs from the
// NAS copy, so no stitch condition holds the R2 copy.
func (r *rules) decideWindowOnEvidence(o object, k kind, catalogOnNAS bool) (class, string) {
	e, ok := r.Evidence[o.Key]
	switch {
	case (!ok || !e.Match) && catalogOnNAS:
		return protectWindowStale, "nas_evidence_missing"
	case !ok || !e.Match:
		return protectWindowNotOnNAS, string(k)
	case e.Verified < e.NASMTime:
		return protectWindowStale, "nas_file_changed_after_verify"
	case e.Verified < o.MTime:
		return protectWindowStale, "r2_object_changed_after_verify"
	}
	if rule, ok := r.Keys[o.Key]; ok {
		return rule.Class, rule.Reason
	}
	if o.MTime >= r.RecentFrom {
		return protectRecentWrite, string(k)
	}
	return deleteWindowOnNAS, string(k) + ":" + topPrefix(o.Key)
}

const genericFolder = "recordings"

// plazaFolder is the folder a managed RAW key files its stream under:
// managed/acct-N/<folder>/..., or recordings/<id> for stoarama_v1 naming,
// whose first component is shared by every recording. "" for other keys.
func plazaFolder(key string) string {
	parts := strings.Split(key, "/")
	if len(parts) < 4 || parts[0] != "managed" || !strings.HasPrefix(parts[1], "acct-") {
		return ""
	}
	if parts[2] == genericFolder {
		return parts[2] + "/" + parts[3]
	}
	return parts[2]
}

// topPrefix names the directory a key sits in, at most two levels deep.
func topPrefix(key string) string {
	parts := strings.Split(key, "/")
	switch {
	case len(parts) == 1:
		return "(root)"
	case len(parts) == 2:
		return parts[0]
	}
	return parts[0] + "/" + parts[1]
}
