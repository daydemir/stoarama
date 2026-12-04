package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"golang.org/x/text/unicode/norm"
)

// keV3Gate is one v3verify --md5 receipt directory, checked end to end: receipt.json passes with md5 under the
// pinned walker with every count exact, manifest.tsv and walk.jsonl are exactly the bytes it hashed, and every walk
// line is a typed [status, size, md5, key] row: ok, the manifest's size and MD5 = ETag, for the NFD form of exactly
// that key, in key order.
type keV3Gate struct {
	ReceiptSHA, ManifestSHA, WalkSHA, WalkerSHA string
	VerifiedAt                                  time.Time
	Members                                     []keV3Custody // Key, Size, ETag, NFD; identity is not the gate's
}

func readKEV3Gate(read func(string, string) (sourceFile, error), dir, walker string) (keV3Gate, error) {
	var g keV3Gate
	rec, err := read("gate_receipt", filepath.Join(dir, "receipt.json"))
	if err != nil {
		return g, err
	}
	var r struct {
		ManifestSHA   string `json:"manifest_sha256"`
		ManifestKeys  int    `json:"manifest_keys"`
		ManifestBytes int64  `json:"manifest_bytes"`
		UUID          string `json:"v3_uuid"`
		Mount         string `json:"mount"`
		FS            string `json:"fs_type"`
		MD5           bool   `json:"md5"`
		VerifiedAt    string `json:"verified_at"`
		WalkSHA       string `json:"walk_sha256"`
		WalkerSHA     string `json:"walker_sha256"`
		Match         int    `json:"match"`
		Missing       int    `json:"missing"`
		Differ        int    `json:"differ"`
		Clash         int    `json:"clash"`
		Pass          bool   `json:"pass"`
	}
	if err := json.Unmarshal(rec.data, &r); err != nil {
		return g, fmt.Errorf("gate receipt: %w", err)
	}
	if !r.Pass || !r.MD5 || r.Missing != 0 || r.Differ != 0 || r.Clash != 0 || r.ManifestKeys <= 0 || r.Match != r.ManifestKeys {
		return g, errors.New("gate receipt is not a passing v3verify --md5 receipt with every key matched")
	}
	if r.UUID != keV3VolumeUUID || r.Mount != "/Volumes/V3" || r.FS != "hfs" {
		return g, errors.New("gate receipt is not for the V3 volume")
	}
	if !keV3Hex64.MatchString(walker) || r.WalkerSHA != walker {
		return g, fmt.Errorf("gate walker %s is not the pinned --walker-sha256", r.WalkerSHA)
	}
	if g.VerifiedAt, err = time.Parse(time.RFC3339, r.VerifiedAt); err != nil {
		return g, errors.New("gate receipt has no verified_at")
	}
	manifest, err := read("gate_manifest", filepath.Join(dir, "manifest.tsv"))
	if err != nil {
		return g, err
	}
	walk, err := read("gate_walk", filepath.Join(dir, "walk.jsonl"))
	if err != nil {
		return g, err
	}
	if manifest.sha != r.ManifestSHA || walk.sha != r.WalkSHA {
		return g, errors.New("gate manifest.tsv or walk.jsonl is not the bytes its receipt hashed")
	}
	seen := map[string]bool{}
	var total int64
	if err := manifest.eachTSV(3, func(c []string) error {
		size, err := strconv.ParseInt(c[1], 10, 64)
		if err != nil || size <= 0 || !keV3ETag.MatchString(c[2]) || seen[c[0]] || !norm.NFC.IsNormalString(c[0]) {
			return fmt.Errorf("gate manifest row %q: want a unique NFC key, a positive size and a single-part ETag", c[0])
		}
		seen[c[0]] = true
		total += size
		g.Members = append(g.Members, keV3Custody{Key: c[0], Size: size, ETag: c[2]})
		return nil
	}); err != nil {
		return g, err
	}
	if total != r.ManifestBytes {
		return g, fmt.Errorf("gate manifest holds %d bytes, its receipt %d", total, r.ManifestBytes)
	}
	sort.Slice(g.Members, func(i, j int) bool { return g.Members[i].Key < g.Members[j].Key })
	i := 0
	if err := walk.eachLine(func(line string) error {
		var row []json.RawMessage
		var status, digest, nfd string
		var size int64
		if err := json.Unmarshal([]byte(line), &row); err != nil || len(row) != 4 || json.Unmarshal(row[0], &status) != nil ||
			json.Unmarshal(row[1], &size) != nil || json.Unmarshal(row[2], &digest) != nil || json.Unmarshal(row[3], &nfd) != nil {
			return errors.New("walk line is not a [status, size, md5, key] row")
		}
		if i >= len(g.Members) || status != "ok" {
			return errors.New("walk line is extra or not ok")
		}
		m := &g.Members[i]
		if nfd != norm.NFD.String(m.Key) || size != m.Size || digest != m.ETag {
			return fmt.Errorf("walk line for %q does not prove its manifest size and MD5", m.Key)
		}
		m.NFD = []byte(nfd)
		i++
		return nil
	}); err != nil {
		return g, err
	}
	if i != len(g.Members) || i != r.ManifestKeys {
		return g, fmt.Errorf("gate walk proves %d of %d keys", i, len(g.Members))
	}
	g.ReceiptSHA, g.ManifestSHA, g.WalkSHA, g.WalkerSHA = rec.sha, manifest.sha, walk.sha, walker
	return g, nil
}

// keV3MaxAge checks a reviewed --gate-max-age: given, positive, and within keV3GateMaxAge.
func keV3MaxAge(d time.Duration) error {
	if d <= 0 || d > keV3GateMaxAge {
		return fmt.Errorf("--gate-max-age %s must be given, positive and at most %s", d, keV3GateMaxAge)
	}
	return nil
}

// keV3Fresh refuses a gate verified longer than maxAge ago, or in the future (beyond a minute of clock skew).
func keV3Fresh(g keV3Gate, maxAge time.Duration) error {
	age := clock().Sub(g.VerifiedAt)
	if age < -time.Minute || age > maxAge {
		return fmt.Errorf("gate verified at %s is not within %s of now", g.VerifiedAt.Format(time.RFC3339), maxAge)
	}
	return nil
}

// keV3Copying reads every v3copy ledger under root (ledger-*) and returns the keys a copier may still write: the
// members of each planned chunk with no chunks.jsonl line, in each ledger not yet closed. Each ledger's plan was
// written in full before its first GET (plan.json and plan/chunk-N.tsv, queued chunks included) and must be intact:
// every planned chunk file present with its hash, no other, and every line naming a planned chunk once with its
// hash. A ledger without a plan, or an open one from the old copier that wrote over existing files, refuses.
func keV3Copying(root string) (map[string]bool, error) {
	dirs, err := filepath.Glob(filepath.Join(root, "ledger-*"))
	if err != nil || len(dirs) == 0 {
		return nil, fmt.Errorf("no copier ledger under %s", root)
	}
	busy := map[string]bool{}
	for _, dir := range dirs {
		var plan struct {
			NoClobber bool     `json:"no_clobber"`
			Chunks    int      `json:"chunks"`
			Members   []string `json:"members_sha256"`
		}
		in := newInputSet()
		pf, err := in.file(filepath.Join(dir, "plan.json"))
		if err != nil {
			return nil, fmt.Errorf("%s has no plan: %w", dir, err)
		}
		if err := json.Unmarshal(pf.data, &plan); err != nil || plan.Chunks != len(plan.Members) {
			return nil, fmt.Errorf("%s: bad plan.json", dir)
		}
		files, err := filepath.Glob(filepath.Join(dir, "plan", "*"))
		if err != nil || len(files) != plan.Chunks {
			return nil, fmt.Errorf("%s: %d plan files for %d chunks", dir, len(files), plan.Chunks)
		}
		_, err = os.Stat(filepath.Join(dir, "closed.json"))
		closed := err == nil
		if !closed && !plan.NoClobber {
			return nil, fmt.Errorf("%s is an open ledger of the old copier, which wrote over existing files", dir)
		}
		finished := map[int]bool{}
		if log, err := in.file(filepath.Join(dir, "chunks.jsonl")); err == nil {
			if err := log.eachLine(func(line string) error {
				var c struct {
					Chunk *int   `json:"chunk"`
					Exit  *int   `json:"exit"`
					SHA   string `json:"members_sha256"`
				}
				if err := json.Unmarshal([]byte(line), &c); err != nil || c.Chunk == nil || c.Exit == nil ||
					*c.Chunk < 0 || *c.Chunk >= plan.Chunks || finished[*c.Chunk] || plan.Members[*c.Chunk] != c.SHA {
					return errors.New("chunks.jsonl line is malformed, repeated or not a planned chunk")
				}
				finished[*c.Chunk] = true
				return nil
			}); err != nil {
				return nil, err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		for i := 0; i < plan.Chunks; i++ {
			f, err := in.file(filepath.Join(dir, "plan", fmt.Sprintf("chunk-%05d.tsv", i)))
			if err != nil || f.sha != plan.Members[i] {
				return nil, fmt.Errorf("%s: planned chunk %d is missing or changed", dir, i)
			}
			if closed || finished[i] {
				continue
			}
			if err := f.eachTSV(2, func(c []string) error { busy[c[0]] = true; return nil }); err != nil {
				return nil, err
			}
		}
	}
	return busy, nil
}

func keV3NotCopying(keys []keV3Custody, busy map[string]bool) error {
	for _, m := range keys {
		if busy[m.Key] {
			return fmt.Errorf("%q is in a copier chunk that has not finished", m.Key)
		}
	}
	return nil
}
