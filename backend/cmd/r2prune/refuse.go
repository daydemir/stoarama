package main

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// The refuse roster is the live GSS delivery protection list: every R2 key a
// live page links. Its rows are TSV whose last column is the key, so the
// operator's 2-column `page_link<TAB>key` export is read as is and a plain
// one-key-per-line list works too. A key on this list is protected by key
// alone - most rows have no SHA-256 and so could never be a K row.

// loadRefuse reads every --refuse-keys roster and the previous run's copy, from
// the same bytes inputSet already holds for each path. The union is the refuse
// set; it is pinned by digest here and re-hashed with every other input before
// each batch. Every --refuse-release list is read the same way and validated
// against K: a released key must be bound by a served cover and hold no K row.
func (a *admission) loadRefuse(in *inputSet, keys []string, previous string, release []string) error {
	a.refuse = map[string]bool{}
	for _, path := range keys {
		src, err := in.file(path)
		if err != nil {
			return err
		}
		n, err := parseRefuse(src, a.refuse)
		if err != nil {
			return err
		}
		// Every roster file must name at least one key: an empty file is a
		// roster that was never generated, not a page set with no links.
		if n == 0 {
			return fmt.Errorf("%s names no refuse keys: an empty roster refuses the run", src.path)
		}
	}
	// An empty set is not a licence to delete: it can only arise from an empty
	// file, which the per-file check above already refuses.
	prev := map[string]bool{}
	src, err := in.file(previous)
	if err != nil {
		return err
	}
	if _, err := parseRefuse(src, prev); err != nil {
		return err
	}
	if len(prev) == 0 {
		return errors.New("--refuse-previous is empty: a first run passes the current refuse roster as the previous one")
	}
	// The pinned release list: the only roster keys the owner approved to go.
	// An empty set is safe (it releases nothing), so no per-file row minimum.
	a.release = map[string]bool{}
	for _, path := range release {
		src, err := in.file(path)
		if err != nil {
			return err
		}
		if _, err := parseRelease(src, a.release); err != nil {
			return err
		}
	}
	for _, key := range sortedKeys(a.release) {
		// A key named as both refused and released has two contradictory
		// stories: the roster would still protect it, so the run refuses.
		if a.refuse[key] {
			return fmt.Errorf("refuse-release key %q is still a --refuse-keys key: ambiguous release", key)
		}
		if err := a.checkRelease(key); err != nil {
			return err
		}
	}
	if len(a.release) > 0 {
		a.releaseDigest = digestOf(sortedKeys(a.release))
	}
	a.releaseCount = len(a.release)
	// The roster may only grow, except by a key the pinned release list names:
	// a key the previous run refused must still be refused or explicitly
	// released, or the live delivery lost a protection unnoticed.
	for _, key := range sortedKeys(prev) {
		if !a.refuse[key] && !a.release[key] {
			return fmt.Errorf("refuse-previous key %q is missing from --refuse-keys and --refuse-release: the refuse roster may only grow", key)
		}
	}
	a.refuseCount = len(a.refuse)
	a.refuseDigest = digestOf(sortedKeys(a.refuse))
	return nil
}

// parseRefuse adds every key on a roster's non-empty lines to set, and returns
// how many key rows it read. The last tab-separated column is the key, so a
// row's leading columns (a page link, a table name) carry no meaning and a
// one-column list parses the same way. An empty key names nothing and refuses
// the run rather than joining the set.
func parseRefuse(src sourceFile, set map[string]bool) (int, error) {
	rows := 0
	err := src.eachLine(func(line string) error {
		cols := strings.Split(line, "\t")
		// Exactly one or two columns: a tab inside a key would otherwise leave
		// only its tail refused and the real object deletable.
		if len(cols) > 2 {
			return fmt.Errorf("refuse row has %d tab-separated columns, want 1 or 2", len(cols))
		}
		key := cols[len(cols)-1]
		if key == "" {
			return errors.New("empty refuse key")
		}
		// A padded, CR-terminated or BOM-prefixed key is a different string from
		// the object it means to protect: refuse the run instead of guessing.
		if strings.TrimSpace(key) != key || strings.HasPrefix(key, "\uFEFF") {
			return fmt.Errorf("refuse key %q has surrounding whitespace or a byte-order mark", key)
		}
		set[key] = true
		rows++
		return nil
	})
	return rows, err
}

// parseRelease adds every key on a release list's non-empty lines to set and
// returns how many rows it read. The list is strictly one column: a page-link
// row or a tab inside a key would name a different string from the object the
// owner released, so both refuse the run rather than admitting the wrong key.
// Duplicates are fine; the set records each key once.
func parseRelease(src sourceFile, set map[string]bool) (int, error) {
	rows := 0
	err := src.eachLine(func(line string) error {
		if strings.Contains(line, "\t") {
			return errors.New("release row has a tab: a release list is exactly one key per line")
		}
		key := line
		if key == "" {
			return errors.New("empty release key")
		}
		if strings.TrimSpace(key) != key || strings.HasPrefix(key, "\uFEFF") {
			return fmt.Errorf("release key %q has surrounding whitespace or a byte-order mark", key)
		}
		set[key] = true
		rows++
		return nil
	})
	return rows, err
}

// checkRelease refuses the whole run for a release key that does not satisfy
// either release basis. The served-cover basis holds when K holds at least one
// `served` row whose cover binding matches the candidate receipt's bytes. The
// old-generation basis holds when --old-generation-keys names the key at
// exactly its candidate listing size. Both require that K holds no row for the
// key itself (so no generation registry can contain it). It runs at load time
// and again at every batch boundary.
func (a *admission) checkRelease(key string) error {
	if _, ok := a.keep[key]; ok {
		return fmt.Errorf("refuse-release key %q is a keep-list row: a generation registry may contain it, so it stays refused", key)
	}
	receipt, ok := a.receipts[key]
	if !ok {
		return fmt.Errorf("refuse-release key %q has no candidate receipt: no served cover can be bound to it, and no listing size can be compared", key)
	}
	for _, k := range a.keep {
		if k.Source == keepSourceServed && k.covers(key, receipt.Size, receipt.SHA256) {
			return nil
		}
	}
	// The third basis, alternate like the old-generation one: under the
	// inventory proof a released roster key may rest on its NAS survivor rather
	// than a served cover. The survivor row must be a NAS copy whose relative
	// path the key names exactly (key == "managed/acct-47/" + relative_path) at
	// the candidate's listing size, its --nas-keep20 row must carry that same
	// size with no mutation at or after its readback, and the rules must then
	// re-decide the key to delete_window_20d_on_nas on that same evidence.
	if a.nasBasis == basisInventory {
		if row, ok := a.survivors[key]; ok && row.Survivor.Store == "nas" {
			if err := a.checkInventoryRelease(key, row.Survivor, receipt.Size); err != nil {
				return err
			}
			return nil
		}
		if n, ok := a.inventoryMapFor(key); ok {
			return fmt.Errorf("refuse-release key %q maps to nas-keep20 %s at %d bytes but carries no nas survivor row", key, n.RelativePath, n.Size)
		}
	}
	// The old-generation basis is alternate, not additional: the object must be
	// named by the pinned list at exactly the bytes the receipt read.
	if size, ok := a.oldGen[key]; ok {
		if size == receipt.Size {
			return nil
		}
		return fmt.Errorf("refuse-release key %q is listed in --old-generation-keys at %d bytes, not the candidate's %d", key, size, receipt.Size)
	}
	return fmt.Errorf("refuse-release key %q is bound to no served cover, named by no --old-generation-keys row and maps to no nas-keep20 row", key)
}

// inventoryMapFor reports the --nas-keep20 row a released key maps to: the row
// whose relative_path the key names exactly, at a readback no recorded mutation
// of the path is as new as.
func (a *admission) inventoryMapFor(key string) (nasReceipt, bool) {
	if !strings.HasPrefix(key, managedNASPrefix) {
		return nasReceipt{}, false
	}
	n, ok := a.nas[strings.TrimPrefix(key, managedNASPrefix)]
	if !ok {
		return nasReceipt{}, false
	}
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	if err != nil {
		return nasReceipt{}, false
	}
	if nasMutatedAtOrAfter(a.nasMutations, n.RelativePath, verified) {
		return nasReceipt{}, false
	}
	return n, true
}

// checkInventoryRelease proves one released roster key against a NAS survivor
// row: the row must be a same-bytes NAS copy whose relative path the key names
// exactly, its --nas-keep20 row must list the candidate's size, and no recorded
// mutation of the path may be as new as that readback. Anything else refuses the
// whole run rather than releasing a key on a proof that does not hold.
func (a *admission) checkInventoryRelease(key string, s survivorRef, size int64) error {
	if s.Kind != "same" || s.RelativePath == "" || s.Size != size {
		return fmt.Errorf("refuse-release key %q has no same-bytes NAS survivor at its candidate size", key)
	}
	if key != managedNASPrefix+s.RelativePath {
		return fmt.Errorf("refuse-release key %q names no nas-keep20 path exactly: survivor path is %s", key, s.RelativePath)
	}
	n, ok := a.nas[s.RelativePath]
	if !ok {
		return fmt.Errorf("refuse-release key %q has no nas-keep20 row for %s", key, s.RelativePath)
	}
	if n.Size != size {
		return fmt.Errorf("refuse-release key %q maps to nas-keep20 %s at %d bytes, not the candidate's %d",
			key, n.RelativePath, n.Size, size)
	}
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	if err != nil {
		return fmt.Errorf("nas-keep20 %s: verified_at: %w", n.RelativePath, err)
	}
	if nasMutatedAtOrAfter(a.nasMutations, n.RelativePath, verified) {
		return fmt.Errorf("refuse-release key %q rests on %s, mutated at or after its %s readback",
			key, n.RelativePath, n.VerifiedAt)
	}
	return nil
}

// retireWithoutSurvivor reports whether this key may leave with no survivor row
// at all: only under the exact retire acknowledgement, only for a key the
// pinned release list named and the pinned old-generation list holds, never for
// a K row, and only for a row the rules put in a delete class.
func (a *admission) retireWithoutSurvivor(key string, c class) bool {
	if !a.retire || !c.deletes() {
		return false
	}
	if !a.release[key] {
		return false
	}
	if _, ok := a.keep[key]; ok {
		return false
	}
	_, ok := a.oldGen[key]
	return ok
}

// refused reports whether a key is on the refuse roster. Only a candidate is
// judged by this: a survivor on the roster is protected, not deleted. A key the
// pinned release list names never reaches here as refused: loadRefuse refuses a
// key named both refused and released, so a released key is simply an ordinary
// candidate that every other admission rule still judges.
func (a *admission) refused(key string) bool {
	return a.refuse[key]
}
