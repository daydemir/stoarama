package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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

// nasReceipt is one --nas-keep20 row: a NAS readback that verified one path's
// exact bytes at one instant.
type nasReceipt struct {
	RelativePath string `json:"relative_path"`
	Size         int64  `json:"size"`
	SHA256       string `json:"sha256"`
	VerifiedAt   string `json:"verified_at"`
}

// admission is every proof a delete-class key must carry before it may leave
// R2: the keep list K, that candidate's survivor, the NAS readback receipts, and
// the digest of the opaque best-14 pins. Both plan and delete load it from the
// same bytes, so delete re-proves each admission before the wire.
type admission struct {
	keep      map[string]keepObject
	survivors map[string]survivorRow
	nas       map[string]nasReceipt
	pinsPath  string
	pins      string // SHA-256 of the pins file as planned
}

// loadAdmission loads and validates every admission proof. The keep list is
// required at least once; an unreadable, duplicated or malformed proof refuses
// the run rather than admitting a key.
func loadAdmission(f ruleFiles) (*admission, error) {
	if len(f.keep) == 0 || f.survivors == "" || f.nasKeep20 == "" || f.best14Pins == "" {
		return nil, errors.New("--keep (at least one), --survivors, --nas-keep20 and --best14-pins are required")
	}
	a := &admission{keep: map[string]keepObject{}, survivors: map[string]survivorRow{},
		nas: map[string]nasReceipt{}, pinsPath: f.best14Pins}
	for _, path := range f.keep {
		if err := a.loadKeep(path); err != nil {
			return nil, err
		}
	}
	if err := a.loadSurvivors(f.survivors); err != nil {
		return nil, err
	}
	if err := a.loadNAS(f.nasKeep20); err != nil {
		return nil, err
	}
	var err error
	if a.pins, err = fileSHA256(f.best14Pins); err != nil {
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

func (a *admission) loadKeep(path string) error {
	return eachLine(path, func(line string) error {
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
			if prior.Size != row.Size || prior.SHA256 != row.SHA256 || prior.ETag != row.ETag {
				return fmt.Errorf("keep %q appears twice with different size, sha256 or etag", row.Key)
			}
			return nil
		}
		a.keep[row.Key] = row
		return nil
	})
}

func (a *admission) loadSurvivors(path string) error {
	return eachLine(path, func(line string) error {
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

// loadNAS reads the readback receipts. An empty file is how a run says no
// candidate is held on NAS.
func (a *admission) loadNAS(path string) error {
	return eachLine(path, func(line string) error {
		var row nasReceipt
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.RelativePath == "" || !isSHA256(row.SHA256) || row.Size <= 0 {
			return fmt.Errorf("bad nas-keep20 row for %q", row.RelativePath)
		}
		if _, err := time.Parse(time.RFC3339, row.VerifiedAt); err != nil {
			return fmt.Errorf("nas-keep20 %s: verified_at: %w", row.RelativePath, err)
		}
		if prior, ok := a.nas[row.RelativePath]; ok {
			if prior != row {
				return fmt.Errorf("nas-keep20 %q appears twice with different receipts", row.RelativePath)
			}
			return nil
		}
		a.nas[row.RelativePath] = row
		return nil
	})
}

// admissionReason is the one reported reason per admission protect class, so
// summary.json counts each refusal exactly once per class.
var admissionReason = map[class]string{
	protectKeepList:            "keep_list",
	protectNoSurvivor:          "no_survivor",
	protectSurvivorUnprotected: "survivor_unprotected",
	protectSurvivorUnverified:  "survivor_unverified",
	protectSurvivorMismatch:    "survivor_mismatch",
	protectSurvivorUnknown:     "survivor_unknown",
	protectCoverUnbound:        "cover_unbound",
}

// admit reports the protect class that keeps a delete-class row out of the
// manifest, or ok false when its survivor proof holds. The candidate sha256 is
// the one the survivors file records. Any row these proofs do not cover is
// kept, never deleted.
func (a *admission) admit(o object, sha string) (class, bool) {
	if _, ok := a.keep[o.Key]; ok {
		return protectKeepList, true
	}
	row, ok := a.survivors[o.Key]
	if !ok || !isSHA256(sha) {
		return protectNoSurvivor, true
	}
	s := row.Survivor
	switch s.Store {
	case "r2":
		k, kept := a.keep[s.Key]
		switch {
		case s.Key == o.Key, !kept, k.SHA256 != s.SHA256, k.Size != s.Size, k.ETag == "":
			return protectSurvivorUnprotected, true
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
	case "cover":
		if s.Store != "r2" || !a.keep[s.Key].covers(o.Key, o.Size, sha) {
			return protectCoverUnbound, true
		}
	default:
		return protectSurvivorUnknown, true
	}
	return "", false
}

// checkNASFresh refuses the whole run when any NAS survivor a manifest row
// names was verified longer than maxAge before the run started. A readback the
// manifest needs must be live now, not one carried over from plan time.
func (a *admission) checkNASFresh(manifestPath string, started time.Time, maxAge time.Duration) error {
	checked := map[string]bool{}
	return eachLine(manifestPath, func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Survivor == nil || row.Survivor.Store != "nas" {
			return nil
		}
		path := row.Survivor.RelativePath
		if checked[path] {
			return nil
		}
		checked[path] = true
		n, ok := a.nas[path]
		if !ok {
			// The row's own admission check records it, and it never deletes.
			return nil
		}
		at, err := time.Parse(time.RFC3339, n.VerifiedAt)
		if err != nil {
			return fmt.Errorf("nas-keep20 %s: verified_at: %w", path, err)
		}
		if started.Sub(at) > maxAge {
			return fmt.Errorf("nas-keep20 %s was verified at %s, older than %s before the run", path, n.VerifiedAt, maxAge)
		}
		return nil
	})
}
