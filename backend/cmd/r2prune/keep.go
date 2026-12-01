package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// keepObject is one row of --keep, the positive keep list K: an object whose
// exact bytes this run must never delete, plus, optionally, the originals it is
// a verified stitched cover of. Everything that is not named here is unknown and
// therefore kept.
type keepObject struct {
	Key    string     `json:"key"`
	Size   int64      `json:"size"`
	SHA256 string     `json:"sha256"`
	ETag   string     `json:"etag"`
	Source string     `json:"source"`
	Covers []coverRef `json:"covers,omitempty"`
}

// unlockedSurvivorsAck is the exact value --unlocked-survivors-ack accepts: a
// pinned acknowledgement that the K deleter is the primary guard, with no bucket
// lock behind it. It is a constant, never a configurable string, so admitting an
// unlocked survivor takes the operator's literal word and cannot be widened by
// a value chosen at run time.
const unlockedSurvivorsAck = "k-deleter-primary-guard-no-bucket-lock-20261129"

// K sources an unlocked R2 survivor may come from. Each names a copy the keep
// list already holds as a protected primary - the served generation, a
// rollback, or a stitched cover the KE roster holds - so the K deleter's own
// rule is the guard when the bucket lock is absent. Every other source
// (ke-sole-copy among them) is a copy with no such guarantee and is never
// admitted unlocked.
const (
	keepSourceServed   = "served"
	keepSourceRollback = "rollback"
	keepSourceKECover  = "ke-cover"
)

// coverRef is one original whose exact bytes a keep-list object is a verified
// stitched cover of.
type coverRef struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// covers reports whether the keep object is a verified stitched cover of the
// exact bytes named.
func (k keepObject) covers(key string, size int64, sha string) bool {
	for _, c := range k.Covers {
		if c.Key == key && c.Size == size && c.SHA256 == sha {
			return true
		}
	}
	return false
}

// sameRow reports whether two K rows for one key say exactly the same thing.
// The covers list is compared as a multiset: its order carries no meaning, but
// a missing, extra or duplicated cover is a different row.
func (k keepObject) sameRow(o keepObject) bool {
	if k.Key != o.Key || k.Size != o.Size || k.SHA256 != o.SHA256 || k.ETag != o.ETag || k.Source != o.Source {
		return false
	}
	if len(k.Covers) != len(o.Covers) {
		return false
	}
	left := make(map[coverRef]int, len(k.Covers))
	for _, c := range k.Covers {
		left[c]++
	}
	for _, c := range o.Covers {
		if left[c] == 0 {
			return false
		}
		left[c]--
	}
	return true
}

// multipartETag reports whether an ETag carries S3/R2's "-N" multipart suffix,
// whose value is a part count digest rather than the content's MD5. Only a
// trailing dash followed by digits is that suffix; any other dash is part of
// the value itself.
func multipartETag(etag string) bool {
	etag = trimETag(etag)
	i := strings.LastIndex(etag, "-")
	if i <= 0 || i == len(etag)-1 {
		return false
	}
	for _, c := range etag[i+1:] {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// singlePartMD5 reports whether an ETag is a single-part object's content
// digest: exactly 32 hex characters and no "-N" multipart suffix. Only that
// value is a digest of the bytes; a multipart ETag digests the part layout, and
// anything else (an opaque token, an empty string) digests nothing this run can
// compare, so neither can prove two objects hold the same bytes.
func singlePartMD5(etag string) bool {
	etag = trimETag(etag)
	if len(etag) != 32 || multipartETag(etag) {
		return false
	}
	_, err := hex.DecodeString(etag)
	return err == nil
}

// singlePartETagEquals reports whether this keep row's ETag and the given
// candidate ETag are both a single-part MD5 and the same value. Only that
// equality proves the two objects hold the same bytes.
func (k keepObject) singlePartETagEquals(candidate string) bool {
	if !singlePartMD5(candidate) || !singlePartMD5(k.ETag) {
		return false
	}
	return trimETag(k.ETag) == trimETag(candidate)
}

// survivorRef is the one copy of a candidate's bytes an admission proof names:
// an R2 keep-list key, or a NAS path with a readback receipt.
type survivorRef struct {
	Store        string `json:"store"`
	Key          string `json:"key"`
	RelativePath string `json:"relative_path"`
	Size         int64  `json:"size"`
	SHA256       string `json:"sha256"`
	Kind         string `json:"kind"`
}

// survivorRow is one --survivors row: a candidate key, the SHA-256 its bytes
// were read as, and the copy that holds them.
type survivorRow struct {
	Key      string      `json:"key"`
	SHA256   string      `json:"sha256"`
	Survivor survivorRef `json:"survivor"`
}

// candidateReceipt is one --candidate-receipts row: an independent readback of
// the candidate object itself. It is the only place a candidate's SHA-256 may
// come from, so the survivor proof can be checked against something that was
// not produced by the same pass that chose what to keep.
type candidateReceipt struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	ETag   string `json:"etag"`
	SHA256 string `json:"sha256"`
	Source string `json:"source"`
}

// nasReceipt is one --nas-keep20 row: a NAS readback that verified one path's
// exact bytes at one instant.
type nasReceipt struct {
	RelativePath string `json:"relative_path"`
	Size         int64  `json:"size"`
	SHA256       string `json:"sha256"`
	VerifiedAt   string `json:"verified_at"`
}

// clock is the time source admission uses, so a test can place a NAS readback
// in the future without sleeping.
var clock = time.Now

// futureReceiptSlack is how far ahead of the load-time clock a NAS readback
// may claim to have been verified: a small clock skew, never a real future.
const futureReceiptSlack = 2 * time.Minute

// admission is every proof a delete-class key must carry before it may leave
// R2: the keep list K, that candidate's independent receipt, its survivor, the
// NAS readback receipts, the allowed prefixes and the digest of the opaque
// best-14 pins. Both plan and delete load it from the same bytes, so delete
// re-proves each admission before the wire.
type admission struct {
	keep      map[string]keepObject
	survivors map[string]survivorRow
	receipts  map[string]candidateReceipt
	nas       map[string]nasReceipt
	allowed   []string
	locked    lockedPrefixes
	// unlocked is set only by the exact --unlocked-survivors-ack constant: the
	// run's acknowledgement that every other R2 delete path is held and that no
	// GSS release, K write or lock change may happen while it runs.
	unlocked bool
	sources  []string
	// kePlan is the pinned KE raw cover plan, loaded only when the operator
	// acknowledged --ke-raw-cover-class. Nil disables the class entirely, which
	// is the default: without it a Keep Everything raw is protected exactly as
	// before the class existed.
	kePlan *keCoverPlan
	// kePlanKeys is the set of raw keys the pinned plan names. It is nil unless
	// the operator acknowledged the class, so a KE raw is never a candidate for
	// deleteRawKECovered without both the acknowledgement and the plan. Candidacy
	// only: admit re-proves every custody fact.
	kePlanKeys map[string]bool
	// keIntents is the fsynced intent log the class requires before a wire
	// call, and keUnresolved the raw keys an earlier run left unresolved.
	keIntents    *keCoverIntentLog
	keUnresolved map[string]bool
	maxAge       time.Duration // --nas-max-age, re-checked before every batch
	pins     string        // SHA-256 of the pins file as planned
	loadedAt time.Time
	// refuse is the live GSS delivery roster keyed by R2 key: every key a live
	// page links, which no run may delete even with a full survivor proof.
	// refuseDigest and refuseCount record the set as loaded, for the ledger.
	refuse       map[string]bool
	refuseDigest string
	refuseCount  int
	// release is the pinned set of roster keys the owner explicitly released:
	// each is bound to a served cover and held by no K row, so it leaves the
	// roster protection and becomes an ordinary candidate. releaseDigest and
	// releaseCount record the set as loaded, for the ledger.
	release       map[string]bool
	releaseDigest string
	releaseCount  int
	// oldGen is every --old-generation-keys row keyed by R2 key with the size it
	// was listed at: the second, alternative basis on which a released roster
	// key may leave. oldGenDigest and oldGenCount record the set, for the ledger.
	oldGen       map[string]int64
	oldGenDigest string
	oldGenCount  int
	// currentGenerations are the live and rollback generation ids; no
	// old-generation row may name one. They are pinned in the summary.
	currentGenerations []string
	// retire is set only by the exact --retire-without-survivor
	// old-generation value: an old-generation release is then a retirement, so
	// the key needs no survivor row.
	retire bool
	// nasBasis is --nas-survivor-basis: "" under the freshness rule and
	// basisInventory under the owner's name-and-size proof. Under it a NAS
	// survivor is admitted on its inventory row, and nasMutations is the pinned
	// list of every NAS mutation instant by relative path.
	nasBasis         string
	nasMutations     map[string][]time.Time
	nasMutationCount int
	completeDays     map[streamDay]bool
	completeDayCount int
	// lineage is the pinned --lineage rows by output key and lineageKeys how many
	// it held: the source raws whose NAS inventory rows prove an in-window
	// old-generation joined output. lineageDigest records the set, for the ledger.
	lineage       map[string]lineageRow
	lineageKeys   int
	lineageDigest string
	// files is the run's own configured inputs and want their digests as
	// loaded, so a batch boundary can re-hash every one of them and refuse on
	// any difference from the reviewed plan.
	files ruleFiles
	want  map[string]string
	// pinned are the run's other on-disk inputs (manifest, summary, fresh
	// listing) with the digest the reviewed plan pinned, re-hashed per batch.
	pinned []pinnedInput
}

// pinnedInput is one on-disk input with the digest the run was reviewed with.
type pinnedInput struct {
	name, path, sha string
}

// pin records an on-disk input the batch boundary must re-hash before every
// DeleteObjects.
func (a *admission) pin(name, path, sha string) {
	if path == "" || sha == "" {
		return
	}
	a.pinned = append(a.pinned, pinnedInput{name: name, path: path, sha: sha})
}

// keepSourcesList is the required sources as configured, for the ledger header.
func (f ruleFiles) keepSourcesList() []string {
	var out []string
	for _, s := range strings.Split(f.keepSources, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// recheckInputs re-hashes every pinned input file from disk as it is now and
// refuses when any digest is no longer the one the reviewed plan pinned. This is
// a deliberate second read: a batch boundary must see each file's current bytes,
// not the run's snapshot. Every admission and rule input is covered - all --keep
// files, --keep-previous, survivors, candidate receipts, nas-keep20, best14 pins
// and the Keep Everything roster/protect/identity rule files - so a file that
// grew K or moved a roster row between batches stops the next DeleteObjects.
func (a *admission) recheckInputs() error {
	now, err := a.files.digestsWith(fileSHA256)
	if err != nil {
		return fmt.Errorf("%w: %v", errInputsChanged, err)
	}
	if len(now) != len(a.want) {
		return fmt.Errorf("%w: input set changed", errInputsChanged)
	}
	// Report the first differing input in a stable order, so one run always
	// names the same file for the same change.
	for _, name := range sortedKeysOf(a.want) {
		got, ok := now[name]
		if !ok || got != a.want[name] {
			if name == "best14_pins" {
				return errPinsChanged
			}
			return fmt.Errorf("%w: %s is %s, reviewed %s", errInputsChanged, name, got, a.want[name])
		}
	}
	// The manifest, the reviewed summary and the fresh listing are inputs too:
	// the batch rests on the listing's identity and the manifest's rows.
	for _, p := range a.pinned {
		got, err := fileSHA256(p.path)
		if err != nil {
			return fmt.Errorf("%w: %s: %v", errInputsChanged, p.name, err)
		}
		if got != p.sha {
			return fmt.Errorf("%w: %s is %s, reviewed %s", errInputsChanged, p.name, got, p.sha)
		}
	}
	return nil
}

// allowedKey reports whether a key sits under one of the run's prefixes.
func (a *admission) allowedKey(key string) bool {
	for _, p := range a.allowed {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

// survivorLocked reports whether an R2 survivor key sits under one of the
// prefixes an indefinite, enabled rule of the pinned bucket-lock read-back
// names. A survivor under any other prefix can be deleted or rewritten under
// this run's feet, so it is not a proven copy.
func (a *admission) survivorLocked(key string) bool {
	for _, p := range a.locked.prefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

// unlockedSourceOK reports whether a keep-list row's source names a copy the K
// deleter itself protects without a bucket lock: the served generation, a
// rollback, or a stitched cover the KE roster holds. Any other source, an empty
// one included, is refused.
func unlockedSourceOK(k keepObject) bool {
	switch k.Source {
	case keepSourceServed, keepSourceRollback, keepSourceKECover:
		return true
	}
	return false
}

// survivorFrozen reports whether this run may rest on an R2 survivor copy: it
// sits under a pinned indefinite bucket-lock prefix, or - only with the exact
// unlocked acknowledgement - K holds it from a source that names a protected
// primary. Everything else is not frozen while the run writes.
func (a *admission) survivorFrozen(key string) bool {
	if a.survivorLocked(key) {
		return true
	}
	if !a.unlocked {
		return false
	}
	k, ok := a.keep[key]
	return ok && unlockedSourceOK(k)
}

// loadAdmission loads and validates every admission proof from bytes already
// read once by in. The keep list is required; an unreadable, duplicated or
// malformed proof refuses the run rather than admitting a key.
func loadAdmission(in *inputSet, f ruleFiles) (*admission, error) {
	if len(f.keep) == 0 || f.survivors == "" || f.nasKeep20 == "" || f.best14Pins == "" ||
		f.candidateReceipts == "" || f.keepPrevious == "" || len(f.allowedPrefixes) == 0 ||
		len(f.refuseKeys) == 0 || f.refusePrevious == "" {
		return nil, errors.New("--keep (at least one), --survivors, --nas-keep20, --best14-pins, --candidate-receipts, --keep-previous, --allowed-prefix, --refuse-keys (at least one) and --refuse-previous are required")
	}
	unlocked, err := f.unlockedSurvivors()
	if err != nil {
		return nil, err
	}
	basis, err := f.nasBasis()
	if err != nil {
		return nil, err
	}
	if basis == basisInventory && (f.nasMutations == "" || f.best14CompleteDays == "") {
		return nil, errors.New("--nas-mutations and --best14-complete-days are required with --nas-survivor-basis inventory")
	}
	// The lineage rows rest on the same NAS inventory rows the basis loads, so
	// they are refused without it rather than kept as an unused pin.
	if f.lineage != "" && basis != basisInventory {
		return nil, errors.New("--lineage requires --nas-survivor-basis inventory")
	}
	if f.lockReadback == "" {
		// Without the acknowledgement a lock is mandatory: nothing else freezes
		// an R2 survivor, so a run that cannot name one deletes nothing.
		if !unlocked {
			return nil, errors.New("--lock-readback is required unless --unlocked-survivors-ack names the accepted value")
		}
		if f.lockBucket != "" {
			return nil, errors.New("--lock-bucket names a bucket but no --lock-readback was given")
		}
	} else if f.lockBucket == "" {
		return nil, errors.New("--lock-bucket is required with --lock-readback")
	}
	a := &admission{keep: map[string]keepObject{}, survivors: map[string]survivorRow{},
		receipts: map[string]candidateReceipt{}, nas: map[string]nasReceipt{},
		allowed: f.allowedPrefixes, loadedAt: clock().UTC(), files: f, unlocked: unlocked, nasBasis: basis}
	if f.lockReadback != "" {
		lockSrc, err := in.file(f.lockReadback)
		if err != nil {
			return nil, err
		}
		if a.locked, err = loadLock(lockSrc, f.lockBucket); err != nil {
			return nil, err
		}
	}
	for _, path := range f.keep {
		src, err := in.file(path)
		if err != nil {
			return nil, err
		}
		if err := a.loadKeep(src); err != nil {
			return nil, err
		}
	}
	if len(a.keep) == 0 {
		return nil, errors.New("the keep list is empty: a run always keeps what it cannot name")
	}
	if err := a.loadKeepPrevious(in, f.keepPrevious); err != nil {
		return nil, err
	}
	if err := a.loadKeepSources(f.keepSources); err != nil {
		return nil, err
	}
	if err := a.loadSurvivors(in, f.survivors); err != nil {
		return nil, err
	}
	if err := a.loadReceipts(in, f.candidateReceipts); err != nil {
		return nil, err
	}
	if err := a.loadNAS(in, f.nasKeep20); err != nil {
		return nil, err
	}
	// The inventory basis adds two pinned inputs the freshness rule never reads:
	// every NAS mutation instant for connection 13 and the complete best-14
	// stream-days. Both are loaded once here and re-hashed with every other
	// input at each batch boundary.
	if a.nasBasis == basisInventory {
		if err := a.loadNASMutations(in, f.nasMutations); err != nil {
			return nil, err
		}
		if err := a.loadCompleteDays(in, f.best14CompleteDays); err != nil {
			return nil, err
		}
		// The lineage rows are the third keep-20 proof: they are loaded and
		// re-hashed with every other input, so a row added or changed between
		// batches stops the next wire call.
		if err := a.loadLineageRows(in, f.lineage); err != nil {
			return nil, err
		}
		if a.lineageKeys > 0 {
			a.lineageDigest = digestOf(lineagePins(a.lineage))
		}
	}
	// The old-generation basis is loaded before the roster: a release row is
	// judged against it, so admission must see the same parsed set.
	if err := a.loadOldGeneration(in, f); err != nil {
		return nil, err
	}
	if err := a.loadRefuse(in, f.refuseKeys, f.refusePrevious, f.refuseRelease); err != nil {
		return nil, err
	}
	// The KE raw cover class is loaded last and only when the operator gave the
	// exact acknowledgement. Anything else leaves it off: no plan, no keys, and a
	// KE raw is protected exactly as before this class existed.
	if err := a.loadKECoverClass(f); err != nil {
		return nil, err
	}
	if a.pins, err = in.sha256(f.best14Pins); err != nil {
		return nil, err
	}
	// The baseline a batch boundary re-checks against: every input's digest as
	// this run read it, which is exactly what the plan pinned.
	if a.want, err = f.digests(in); err != nil {
		return nil, err
	}
	return a, nil
}

// isSHA256 reports whether s is 64 hexadecimal characters: a SHA-256 the
// proofs may compare.
func isSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (a *admission) loadKeep(src sourceFile) error {
	return src.eachLine(func(line string) error {
		var row keepObject
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Key == "" {
			return errors.New("empty keep key")
		}
		if !isSHA256(row.SHA256) {
			return fmt.Errorf("keep %q: sha256 %q is not 64 hex characters", row.Key, row.SHA256)
		}
		if row.Size <= 0 {
			return fmt.Errorf("keep %q: non-positive size %d", row.Key, row.Size)
		}
		for _, c := range row.Covers {
			if c.Key == "" || !isSHA256(c.SHA256) || c.Size <= 0 {
				return fmt.Errorf("keep %q: bad covers row for %q", row.Key, c.Key)
			}
		}
		if prior, ok := a.keep[row.Key]; ok {
			// A key may appear twice only as the exact same row: same bytes,
			// same etag, same source and the same cover set. Accepting a
			// partial duplicate would silently keep whichever covers list
			// happened to come first.
			if !prior.sameRow(row) {
				return fmt.Errorf("keep %q appears twice with different size, sha256, etag, source or covers", row.Key)
			}
			return nil
		}
		a.keep[row.Key] = row
		return nil
	})
}

// loadOldGeneration loads the optional old-generation release basis: the pinned
// JSONL rows of keys only older GSS generations reference, the exactly-two
// current generation ids, and the retire acknowledgement. It refuses a row that
// names a live or rollback generation. Absent inputs leave the basis unused.
func (a *admission) loadOldGeneration(in *inputSet, f ruleFiles) error {
	retire, err := f.oldGenerationInputs()
	if err != nil {
		return err
	}
	a.retire = retire
	a.oldGen = map[string]int64{}
	if len(f.oldGenerationKeys) == 0 {
		return nil
	}
	gens, err := f.currentGenerationList()
	if err != nil {
		return err
	}
	a.currentGenerations = gens
	current := map[string]bool{}
	for _, g := range gens {
		current[g] = true
	}
	set, rows, err := f.loadOldGenerations(in, func(row oldGenerationRow) error {
		if current[row.Generation] {
			return fmt.Errorf("old-generation key %q names generation %s, which is live or rollback", row.Key, row.Generation)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if rows == 0 {
		return errors.New("--old-generation-keys names no keys: an empty list releases nothing and refuses the run")
	}
	a.oldGen = set
	a.oldGenCount, a.oldGenDigest = len(set), digestOf(oldGenerationPins(set))
	return nil
}

// loadKECoverClass enables deleteRawKECovered, but only when the operator gave
// the exact pinned acknowledgement AND named both a plan and an intent log. The
// class is default off: an empty flag, a wrong acknowledgement, a missing plan
// or a missing log all leave it off rather than half-enabled, because a
// half-enabled class is the one failure mode this path must never have.
//
// Enabling is per-run and additive: it never changes another class, and every
// other protection still applies to each raw it names.
func (a *admission) loadKECoverClass(f ruleFiles) error {
	a.kePlanKeys = nil
	a.kePlan = nil
	a.keUnresolved = map[string]bool{}
	if f.keRawCoverClass == "" {
		if f.keRawCoverPlan != "" || f.keRawCoverIntents != "" {
			return errors.New("--ke-raw-cover-plan/--ke-raw-cover-intents given without --ke-raw-cover-class " + keRawCoverAck)
		}
		return nil
	}
	if f.keRawCoverClass != keRawCoverAck {
		return fmt.Errorf("--ke-raw-cover-class accepts only %q", keRawCoverAck)
	}
	// The class rests on an unlocked ke-cover survivor, so it requires the same
	// acknowledgement every unlocked KE survivor already requires. Without it
	// there is no freeze on the cover and the class refuses.
	if !a.unlocked {
		return errors.New("--ke-raw-cover-class requires --unlocked-survivors-ack " + unlockedSurvivorsAck)
	}
	plan, err := loadKECoverPlan(f.keRawCoverPlan)
	if err != nil {
		return fmt.Errorf("--ke-raw-cover-plan: %w", err)
	}
	unresolved, err := readKECoverIntents(f.keRawCoverIntents)
	if err != nil {
		return fmt.Errorf("--ke-raw-cover-intents: %w", err)
	}
	log, err := openKECoverIntentLog(f.keRawCoverIntents)
	if err != nil {
		return fmt.Errorf("--ke-raw-cover-intents: %w", err)
	}
	keys := make(map[string]bool, len(plan.byRaw))
	for key := range plan.byRaw {
		keys[key] = true
	}
	a.kePlan = plan
	a.kePlanKeys = keys
	a.keUnresolved = unresolved
	a.keIntents = log
	return nil
}

// loadKeepPrevious enforces that K only grows: every key the previous run kept
// must still be kept here with identical bytes, and a previous list with no rows
// is refused - an absence of history is not evidence that nothing was kept. The
// file may be a copy of this run's own K on a first run.
func (a *admission) loadKeepPrevious(in *inputSet, path string) error {
	src, err := in.file(path)
	if err != nil {
		return err
	}
	rows := 0
	if err := src.eachLine(func(line string) error {
		var row keepObject
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Key == "" {
			return errors.New("empty keep-previous key")
		}
		rows++
		now, ok := a.keep[row.Key]
		if !ok {
			return fmt.Errorf("keep-previous key %q is missing from --keep: the keep list may only grow", row.Key)
		}
		if now.Size != row.Size || now.SHA256 != row.SHA256 || now.ETag != row.ETag {
			return fmt.Errorf("keep-previous key %q changed bytes or etag in --keep", row.Key)
		}
		return nil
	}); err != nil {
		return err
	}
	if rows == 0 {
		return errors.New("--keep-previous is empty: a first run passes its current keep list as the previous one")
	}
	return nil
}

// loadKeepSources refuses unless every requested source names at least one K
// row: a source nobody covers is a hole in the keep list, not an empty set.
func (a *admission) loadKeepSources(list string) error {
	if strings.TrimSpace(list) == "" {
		return errors.New("--keep-sources is required: name the sources the keep list must cover")
	}
	covered := map[string]bool{}
	for _, k := range a.keep {
		if k.Source != "" {
			covered[k.Source] = true
		}
	}
	for _, s := range strings.Split(list, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			return errors.New("--keep-sources has an empty entry")
		}
		if !covered[s] {
			return fmt.Errorf("--keep-sources %q has no row in --keep: the keep list is incomplete", s)
		}
		a.sources = append(a.sources, s)
	}
	return nil
}

func (a *admission) loadSurvivors(in *inputSet, path string) error {
	src, err := in.file(path)
	if err != nil {
		return err
	}
	return src.eachLine(func(line string) error {
		var row survivorRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Key == "" {
			return errors.New("empty survivor candidate key")
		}
		if prior, ok := a.survivors[row.Key]; ok {
			if prior.SHA256 != row.SHA256 || prior.Survivor != row.Survivor {
				return fmt.Errorf("candidate %q appears twice with different survivors", row.Key)
			}
			return nil
		}
		a.survivors[row.Key] = row
		return nil
	})
}

// loadReceipts reads the independent candidate readbacks. A key may appear
// twice only with identical values; any disagreement refuses the run, because a
// candidate with two stories has no verified bytes. Under the inventory basis a
// receipt's SHA-256 is optional: that proof is the path and size, and a receipt
// only has to describe the same object the listing names.
func (a *admission) loadReceipts(in *inputSet, path string) error {
	src, err := in.file(path)
	if err != nil {
		return err
	}
	return src.eachLine(func(line string) error {
		var row candidateReceipt
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Key == "" || row.Size <= 0 || row.ETag == "" {
			return fmt.Errorf("bad candidate receipt for %q", row.Key)
		}
		if row.SHA256 != "" && !isSHA256(row.SHA256) {
			return fmt.Errorf("candidate receipt %q: sha256 %q is not 64 hex characters", row.Key, row.SHA256)
		}
		if row.SHA256 == "" && a.nasBasis != basisInventory {
			return fmt.Errorf("candidate receipt %q: sha256 %q is not 64 hex characters", row.Key, row.SHA256)
		}
		if row.Source != "catalog" && row.Source != "full_body" {
			return fmt.Errorf("candidate receipt %q: source %q is not catalog or full_body", row.Key, row.Source)
		}
		if prior, ok := a.receipts[row.Key]; ok {
			if prior != row {
				return fmt.Errorf("candidate %q has two receipts with different values", row.Key)
			}
			return nil
		}
		a.receipts[row.Key] = row
		return nil
	})
}

// loadNAS reads the readback receipts. An empty file is how a run says no
// candidate is held on NAS. A readback claiming a future instant is refused
// here: an unverifiable age cannot be within any age bound. Under the inventory
// basis the row's SHA-256 is not required: the owner's proof is the exact path
// and size alone.
func (a *admission) loadNAS(in *inputSet, path string) error {
	src, err := in.file(path)
	if err != nil {
		return err
	}
	limit := a.loadedAt.Add(futureReceiptSlack)
	return parseNASReceipts(src, a.nas, limit, a.nasBasis != basisInventory)
}

// parseNASReceipts reads --nas-keep20 rows into out: relative_path, size,
// SHA-256, verified_at. A row must name a path with a positive size and a
// sampled instant no later than limit; two rows for one path may differ in
// nothing. requireSHA is off under the inventory basis, whose proof is the path
// and size.
func parseNASReceipts(src sourceFile, out map[string]nasReceipt, limit time.Time, requireSHA bool) error {
	return src.eachLine(func(line string) error {
		var row nasReceipt
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.RelativePath == "" || row.Size <= 0 {
			return fmt.Errorf("bad nas-keep20 row for %q", row.RelativePath)
		}
		if requireSHA && !isSHA256(row.SHA256) {
			return fmt.Errorf("bad nas-keep20 row for %q", row.RelativePath)
		}
		at, err := time.Parse(time.RFC3339, row.VerifiedAt)
		if err != nil {
			return fmt.Errorf("nas-keep20 %s: verified_at: %w", row.RelativePath, err)
		}
		if !limit.IsZero() && at.After(limit) {
			return fmt.Errorf("nas-keep20 %s: verified_at %s is in the future", row.RelativePath, row.VerifiedAt)
		}
		if prior, ok := out[row.RelativePath]; ok {
			if prior != row {
				return fmt.Errorf("nas-keep20 %q appears twice with different receipts", row.RelativePath)
			}
			return nil
		}
		out[row.RelativePath] = row
		return nil
	})
}

// admissionReason is the one reported reason per admission protect class, so
// summary.json counts each refusal exactly once per class.
var admissionReason = map[class]string{
	protectKeepList:                 "keep_list",
	protectRefuseList:               "refuse_list",
	protectNoSurvivor:               "no_survivor",
	protectCandidateUnverified:      "candidate_unverified",
	protectSurvivorUnprotected:      "survivor_unprotected",
	protectSurvivorUnverified:       "survivor_unverified",
	protectSurvivorMismatch:         "survivor_mismatch",
	protectSurvivorUnknown:          "survivor_unknown",
	protectCoverUnbound:             "cover_unbound",
	protectOutsidePrefix:            "outside_allowed_prefix",
	protectSurvivorUnlocked:         "survivor_unlocked",
	protectNASOutsideWindow:         "nas_survivor_outside_window",
	protectSurvivorMutated:          "survivor_mutated_at_or_after_verify",
	protectNASOwnRowMissing:         "nas_own_inventory_row_missing",
	protectBest14DayIncomplete:      "best14_day_incomplete",
	protectBest14CoverUnserved:      "best14_cover_not_a_served_keep_row",
	protectInventoryDerivedIdentity: "derived_identity",
	protectLineageUnproven:          "lineage_unproven",
}

// admit reports the protect class that keeps a delete-class row out of the
// manifest, or ok false when its proof holds. c is the class the rules decided:
// only an old-generation retirement row may hold with no survivor at all. The
// candidate SHA-256 is the receipt's, never the manifest's and never the
// survivors file's. Under --nas-survivor-basis inventory a NAS survivor is
// admitted on its inventory row instead, and needs no candidate SHA-256. Any
// row these proofs do not cover is kept, never deleted.
func (a *admission) admit(r *rules, o object, c class) (class, bool) {
	if a.refused(o.Key) {
		// The live delivery roster protects by key alone: most of its rows have
		// no SHA-256 and could never be a K row, so proof of bytes is not what
		// keeps them. Nothing admits such a key.
		return protectRefuseList, true
	}
	if _, ok := a.keep[o.Key]; ok {
		return protectKeepList, true
	}
	if !a.allowedKey(o.Key) {
		return protectOutsidePrefix, true
	}
	// The lineage class is a survivor-less delete proved by the pinned rows and
	// the sources' NAS inventory rows: not the retirement's receipt-and-size
	// proof, and not a survivor copy, so it is judged first and on its own.
	if c == deleteWindow20dLineageOnNAS {
		return a.admitLineage(r, o)
	}
	// The KE raw cover class is judged on its own proof, exactly as the lineage
	// class is: it is the only class that may release a KE raw, and its whole
	// authority is the pinned plan plus the cover's live custody. Every other
	// protection was applied by the rules pass before the class was named.
	if c == deleteRawKECovered {
		return a.admitKECover(r, o)
	}
	if a.retireWithoutSurvivor(o.Key, c) {
		// The object is retired, not duplicated, so it carries no survivor row.
		// The independent receipt still has to describe the very object the
		// listing names, and the pinned old-generation row has to list it at
		// exactly that size: that is the whole proof this basis rests on.
		receipt, ok := a.receipts[o.Key]
		if !ok || !isSHA256(receipt.SHA256) || receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key {
			return protectCandidateUnverified, true
		}
		if a.oldGen[o.Key] != o.Size {
			return protectCandidateUnverified, true
		}
		return "", false
	}
	if a.nasBasis == basisInventory {
		// The owner's keep-20-on-NAS rule and the best-14 gate hold for every
		// in-window candidate, not only for the class whose name mentions them
		// and not only for a candidate whose survivor is a NAS row: a survivor
		// names a copy of the bytes, never the candidate's own inventory row.
		if c, held := a.inventoryGates(r, o); held {
			return c, true
		}
	}
	row, ok := a.survivors[o.Key]
	if !ok {
		return protectNoSurvivor, true
	}
	if a.nasBasis == basisInventory && row.Survivor.Store == "nas" {
		// The owner's name-and-size proof: no checksum is compared, so the
		// receipt and survivor SHA-256 gate below does not apply. Every other
		// condition - the row's mapping to the path, the size, the window and
		// the best-14 gates - is the whole proof.
		return a.admitNASInventory(r, o, row)
	}
	if !isSHA256(row.SHA256) {
		return protectNoSurvivor, true
	}
	receipt, ok := a.receipts[o.Key]
	if !ok || !isSHA256(receipt.SHA256) {
		return protectCandidateUnverified, true
	}
	// The receipt must describe the very object the listing (and so the
	// manifest) names, byte for byte, or it verifies some other object.
	if receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key {
		return protectCandidateUnverified, true
	}
	if row.SHA256 != receipt.SHA256 {
		return protectCandidateUnverified, true
	}
	sha := receipt.SHA256
	s := row.Survivor
	switch s.Store {
	case "r2":
		k, kept := a.keep[s.Key]
		switch {
		case s.Key == o.Key, !kept, k.SHA256 != s.SHA256, k.Size != s.Size, k.ETag == "":
			return protectSurvivorUnprotected, true
		// An R2 survivor must also be frozen while this run writes: under a
		// bucket-locked prefix, or - only with the exact unlocked
		// acknowledgement - a K member from a source that names a protected
		// primary. A kept key with neither guarantee can be rewritten or
		// deleted by another writer, so it is not the copy this proof needs.
		case !a.survivorFrozen(s.Key):
			return protectSurvivorUnlocked, true
		}
	case "nas":
		n, receipted := a.nas[s.RelativePath]
		if !receipted || n.SHA256 != s.SHA256 || n.Size != s.Size {
			return protectSurvivorUnverified, true
		}
	default:
		return protectSurvivorUnknown, true
	}
	switch s.Kind {
	case "same":
		if s.SHA256 != sha || s.Size != o.Size {
			return protectSurvivorMismatch, true
		}
		// An R2 "same" survivor claims the very same bytes. Only a single-part
		// MD5 ETag on both sides proves that: the digest is the content's, so
		// equal values mean equal bytes. A multipart ETag digests the part
		// layout, and any non-MD5 value digests nothing, so neither may stand
		// in for the comparison - the key stays.
		if s.Store == "r2" && !a.keep[s.Key].singlePartETagEquals(o.ETag) {
			return protectSurvivorMismatch, true
		}
	case "cover":
		if s.Store != "r2" || !a.keep[s.Key].covers(o.Key, o.Size, sha) {
			return protectCoverUnbound, true
		}
	default:
		return protectSurvivorUnknown, true
	}
	return "", false
}

// candidateSHA is the SHA-256 the survivor proof was made against: the
// independent receipt's, which is the only definition of the candidate's bytes.
// Under the inventory basis a NAS survivor needs no checksum at all, so the
// empty string is that proof's own answer and a receipt, when one exists, must
// still describe the very object the listing names. A lineage row is that same
// proof without a survivor copy.
func (a *admission) candidateSHA(o object) (string, bool) {
	if a.nasBasis == basisInventory {
		if row, ok := a.survivors[o.Key]; ok && row.Survivor.Store == "nas" {
			if receipt, ok := a.receipts[o.Key]; ok {
				if receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key {
					return "", false
				}
			}
			return "", true
		}
		if _, ok := a.lineage[o.Key]; ok && a.oldGen[o.Key] == o.Size {
			if receipt, ok := a.receipts[o.Key]; ok {
				if receipt.Size != o.Size || receipt.ETag != o.ETag || receipt.Key != o.Key {
					return "", false
				}
			}
			return "", true
		}
	}
	r, ok := a.receipts[o.Key]
	if !ok || !isSHA256(r.SHA256) || r.Size != o.Size || r.ETag != o.ETag || r.Key != o.Key {
		return "", false
	}
	return r.SHA256, true
}

// checkNASFresh refuses the whole run when any NAS survivor a manifest row
// names was verified longer than maxAge before at. A readback the manifest
// needs must be live now, not one carried over from plan time. Under the
// inventory basis there is no age bound: the pinned mutation list replaces it,
// so this check becomes the boundary's mutation re-check instead.
func (a *admission) checkNASFresh(manifest sourceFile, at time.Time, maxAge time.Duration) error {
	if a.nasBasis == basisInventory {
		return a.checkNASMutations(manifest)
	}
	checked := map[string]bool{}
	return manifest.eachLine(func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Survivor == nil || row.Survivor.Store != "nas" {
			return nil
		}
		paths := []string{row.Survivor.RelativePath}
		if row.Survivor.Key != "" {
			paths = append(paths, row.Survivor.Key)
		}
		for _, path := range paths {
			if path == "" || checked[path] {
				continue
			}
			checked[path] = true
			if err := a.checkNASAge(path, at, maxAge); err != nil {
				return err
			}
		}
		return nil
	})
}

// checkNASAge refuses one NAS survivor path whose readback is older than
// maxAge before at, or whose receipt cannot be read. A path with no receipt is
// not refused here: the row's own admission check records it and never deletes.
func (a *admission) checkNASAge(path string, at time.Time, maxAge time.Duration) error {
	n, ok := a.nas[path]
	if !ok {
		return nil
	}
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	if err != nil {
		return fmt.Errorf("nas-keep20 %s: verified_at: %w", path, err)
	}
	if at.Sub(verified) > maxAge {
		return fmt.Errorf("nas-keep20 %s was verified at %s, older than %s before the batch", path, n.VerifiedAt, maxAge)
	}
	return nil
}

// checkNASPathMutation proves one NAS survivor path at a batch's wire call under
// the inventory basis: its readback row must still exist at the size the proof
// named, and no recorded mutation of the path may be as new as that readback.
func (a *admission) checkNASPathMutation(path string, size int64) error {
	n, ok := a.nas[path]
	if !ok {
		return fmt.Errorf("nas-keep20 has no row for %s", path)
	}
	if n.Size != size {
		return fmt.Errorf("nas-keep20 %s lists %d bytes, the survivor %d", path, n.Size, size)
	}
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	if err != nil {
		return fmt.Errorf("nas-keep20 %s: verified_at: %w", path, err)
	}
	if nasMutatedAtOrAfter(a.nasMutations, path, verified) {
		return fmt.Errorf("nas-keep20 %s was mutated at or after its %s readback", path, n.VerifiedAt)
	}
	return nil
}

// checkNASMutations is the inventory basis's batch-boundary NAS proof, in
// place of the age bound: every NAS survivor a manifest row names must still
// have its mapping row at the listed size, and no recorded mutation of its path
// may be as new as that row's verified_at.
func (a *admission) checkNASMutations(manifest sourceFile) error {
	checked := map[string]bool{}
	return manifest.eachLine(func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Survivor == nil || row.Survivor.Store != "nas" {
			return nil
		}
		path := row.Survivor.RelativePath
		if path == "" {
			path = row.Survivor.Key
		}
		if path == "" || checked[path] {
			return nil
		}
		checked[path] = true
		n, ok := a.nas[path]
		if !ok {
			return fmt.Errorf("nas-keep20 has no row for %s: the manifest's survivor is unproven", path)
		}
		verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
		if err != nil {
			return fmt.Errorf("nas-keep20 %s: verified_at: %w", path, err)
		}
		if nasMutatedAtOrAfter(a.nasMutations, path, verified) {
			return fmt.Errorf("nas-keep20 %s was mutated at or after its %s readback", path, n.VerifiedAt)
		}
		if n.Size != row.Survivor.Size {
			return fmt.Errorf("nas-keep20 %s lists %d bytes, the survivor %d", path, n.Size, row.Survivor.Size)
		}
		return nil
	})
}
