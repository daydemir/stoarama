package main

import (
	"errors"
	"fmt"
	"strings"
)

// The refuse roster is the live GSS delivery protection list: every R2 key a
// live page links. Its rows are TSV whose last column is the key, so the
// operator's 2-column `page_link<TAB>key` export is read as is and a plain
// one-key-per-line list works too. A key on this list is protected by key
// alone — most rows have no SHA-256 and so could never be a K row.

// loadRefuse reads every --refuse-keys roster and the previous run's copy, from
// the same bytes inputSet already holds for each path. The union is the refuse
// set; it is pinned by digest here and re-hashed with every other input before
// each batch.
func (a *admission) loadRefuse(in *inputSet, keys []string, previous string) error {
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
	// The roster may only grow: a key the previous run refused must still be
	// refused, or the live delivery lost a protection unnoticed.
	for _, key := range sortedKeys(prev) {
		if !a.refuse[key] {
			return fmt.Errorf("refuse-previous key %q is missing from --refuse-keys: the refuse roster may only grow", key)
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

// refused reports whether a key is on the refuse roster. Only a candidate is
// judged by this: a survivor on the roster is protected, not deleted.
func (a *admission) refused(key string) bool {
	return a.refuse[key]
}
