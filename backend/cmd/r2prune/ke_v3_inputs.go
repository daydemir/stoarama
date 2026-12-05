package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/text/unicode/norm"
)

// keV3WalkFormat is a receipt's walk_format (phase2b-design-v3.8-delta.md v3.8.3 §V3 freshness): a strict enum, each
// value pinned to the one v3walk.py that writes it. Every line carries stat = [ino, size, mtime_ns, ctime_ns,
// birthtime_s, gencount], all int64 (no device number: the volume is bound by v3_uuid).
type keV3WalkFormat string

const (
	keV3StatV2 keV3WalkFormat = "stat-v2" // walker v3 (Durham Dec 5 09:26Z): [status, size, md5, key, stat]
	keV3StatV3 keV3WalkFormat = "stat-v3" // walker v4 (~09:47Z): [status, size, md5, key, stat, sha256], the SHA256 of the same read
)

// keV3Walkers pins each format's walker.
var keV3Walkers = map[keV3WalkFormat]string{
	keV3StatV2: "e43c1c63ed3c26e3f755cb4f0cebf6930064236292017a06c07c7421f6deff1f",
	keV3StatV3: "5631240f8610175cb0773f0c29d9360d98d8fb8436182f6ac4228ad65056965f",
}

// keV3NoBaseline are the formats older walkers wrote (none, and the 09:11Z stat-v1): their MD5 receipts vouch for no
// tuple, so every member drops. Any other format refuses the gate.
var keV3NoBaseline = map[keV3WalkFormat]bool{"": true, "stat-v1": true}

// keV3Stat is one leaf's stat tuple as walker v3 and v4 record it.
type keV3Stat [6]int64

var keV3SHA256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// keV3Drop is a gate member dropped from the wave to the re-hash list, and why. Nothing drops softly into a pass.
type keV3Drop struct {
	Key  string
	Size int64
	Why  string
}

// keV3Gate is a v3verify --md5 receipt of any age (the bytes V3 held when hashed) and a v3verify stat receipt within
// the run's age (the bytes unchanged since), each checked end to end, then judged per member: a member stays only when
// its stat line is ok, of its size, with exactly the MD5 walk's tuple. Every other member drops to Rehash. An MD5
// receipt of an older walker has no stat baseline, so every member drops. A stat-v3 MD5 receipt also gives each
// member its V3 SHA256 (keV3Custody.SHA256, the 2c-B bridge's V3 side).
type keV3Gate struct {
	ReceiptSHA, ManifestSHA, WalkSHA, WalkerSHA string
	Format                                      keV3WalkFormat // the MD5 receipt's
	VerifiedAt                                  time.Time      // the MD5 walk's
	StatReceiptSHA, StatWalkSHA                 string
	StatVerifiedAt                              time.Time
	Members                                     []keV3Custody // Key, Size, ETag, NFD; identity is not the gate's
	Rehash                                      []keV3Drop
}

// keV3GateReceipt is receipt.json as v3verify writes it.
type keV3GateReceipt struct {
	ManifestSHA   string         `json:"manifest_sha256"`
	ManifestKeys  int            `json:"manifest_keys"`
	ManifestBytes int64          `json:"manifest_bytes"`
	UUID          string         `json:"v3_uuid"`
	Mount         string         `json:"mount"`
	FS            string         `json:"fs_type"`
	MD5           bool           `json:"md5"`
	WalkFormat    keV3WalkFormat `json:"walk_format"`
	VerifiedAt    string         `json:"verified_at"`
	WalkSHA       string         `json:"walk_sha256"`
	WalkerSHA     string         `json:"walker_sha256"`
	Match         int            `json:"match"`
	Missing       int            `json:"missing"`
	Differ        int            `json:"differ"`
	Clash         int            `json:"clash"`
	Pass          bool           `json:"pass"`
}

// keV3ReceiptDir is one checked receipt directory: receipt.json on the V3 volume, with manifest.tsv and walk.jsonl
// exactly the bytes it hashed.
type keV3ReceiptDir struct {
	r                   keV3GateReceipt
	rec, manifest, walk sourceFile
	verifiedAt          time.Time
}

func readKEV3ReceiptDir(read func(string, string) (sourceFile, error), name, dir string) (keV3ReceiptDir, error) {
	var d keV3ReceiptDir
	var err error
	if d.rec, err = read(name+"_receipt", filepath.Join(dir, "receipt.json")); err != nil {
		return d, err
	}
	if err := json.Unmarshal(d.rec.data, &d.r); err != nil {
		return d, fmt.Errorf("%s receipt: %w", name, err)
	}
	if d.r.UUID != keV3VolumeUUID || d.r.Mount != "/Volumes/V3" || d.r.FS != "hfs" {
		return d, fmt.Errorf("%s receipt is not for the V3 volume", name)
	}
	if d.verifiedAt, err = time.Parse(time.RFC3339, d.r.VerifiedAt); err != nil {
		return d, fmt.Errorf("%s receipt has no verified_at", name)
	}
	if d.manifest, err = read(name+"_manifest", filepath.Join(dir, "manifest.tsv")); err != nil {
		return d, err
	}
	if d.walk, err = read(name+"_walk", filepath.Join(dir, "walk.jsonl")); err != nil {
		return d, err
	}
	if d.manifest.sha != d.r.ManifestSHA || d.walk.sha != d.r.WalkSHA {
		return d, fmt.Errorf("%s manifest.tsv or walk.jsonl is not the bytes its receipt hashed", name)
	}
	return d, nil
}

// keV3WalkLine is one parsed walk line.
type keV3WalkLine struct {
	Status, MD5, NFD, SHA256 string
	Size                     int64
	Stat                     *keV3Stat // nil only on a line that is not ok and carries no tuple
}

// parseKEV3WalkLine is one walk line of format (J8): stat-v2 exactly five elements, stat-v3 exactly six; the fifth
// exactly six JSON integers in int64 range (never a float), or empty only on a line that is not ok; stat-v3's sixth
// 64 lowercase hex on an ok line of an MD5 receipt and ” on every other line. Anything else is malformed.
func parseKEV3WalkLine(line string, format keV3WalkFormat, md5 bool) (keV3WalkLine, error) {
	var w keV3WalkLine
	var row, stat []json.RawMessage
	n := map[keV3WalkFormat]int{keV3StatV2: 5, keV3StatV3: 6}[format]
	bad := fmt.Errorf("walk line is not a %s [status, size, md5, key, stat%s] row", format, map[bool]string{true: ", sha256"}[n == 6])
	if err := json.Unmarshal([]byte(line), &row); err != nil || len(row) != n || json.Unmarshal(row[0], &w.Status) != nil ||
		json.Unmarshal(row[1], &w.Size) != nil || json.Unmarshal(row[2], &w.MD5) != nil || json.Unmarshal(row[3], &w.NFD) != nil ||
		json.Unmarshal(row[4], &stat) != nil || stat == nil {
		return w, bad
	}
	if n == 6 {
		if json.Unmarshal(row[5], &w.SHA256) != nil || keV3SHA256Hex.MatchString(w.SHA256) != (md5 && w.Status == "ok") ||
			(w.SHA256 != "" && !keV3SHA256Hex.MatchString(w.SHA256)) {
			return w, bad
		}
	}
	if len(stat) == 0 && w.Status != "ok" {
		return w, nil
	}
	if len(stat) != len(keV3Stat{}) {
		return w, bad
	}
	w.Stat = new(keV3Stat)
	for i, v := range stat {
		if json.Unmarshal(v, &w.Stat[i]) != nil {
			return w, bad
		}
	}
	return w, nil
}

// readKEV3Gate reads the MD5 receipt in dir and the stat receipt in statDir. The MD5 receipt passes with every key
// matched; its walk proves each manifest key's size and MD5 = ETag and, under a pinned format, its stat tuple (and in
// stat-v3 its SHA256). The stat receipt is a pinned format's (either), no older than the MD5 walk, and whole: one
// well-formed line per manifest key in order. Its pass flag is not required (J4): it is judged per member.
func readKEV3Gate(read func(string, string) (sourceFile, error), dir, statDir string) (keV3Gate, error) {
	var g keV3Gate
	md, err := readKEV3ReceiptDir(read, "gate", dir)
	if err != nil {
		return g, err
	}
	r := md.r
	if !r.Pass || !r.MD5 || r.Missing != 0 || r.Differ != 0 || r.Clash != 0 || r.ManifestKeys <= 0 || r.Match != r.ManifestKeys {
		return g, errors.New("gate receipt is not a passing v3verify --md5 receipt with every key matched")
	}
	walker, baseline := keV3Walkers[r.WalkFormat]
	if !baseline && !keV3NoBaseline[r.WalkFormat] {
		return g, fmt.Errorf("gate walk_format %q is not stat-v2 or stat-v3", r.WalkFormat)
	}
	if baseline && r.WalkerSHA != walker {
		return g, fmt.Errorf("gate walker %s is not %s's pinned walker %s", r.WalkerSHA, r.WalkFormat, walker)
	}
	seen := map[string]bool{}
	var total int64
	if err := md.manifest.eachTSV(3, func(c []string) error {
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
	if total != r.ManifestBytes || len(g.Members) != r.ManifestKeys {
		return g, fmt.Errorf("gate manifest holds %d keys and %d bytes, its receipt %d and %d", len(g.Members), total, r.ManifestKeys, r.ManifestBytes)
	}
	sort.Slice(g.Members, func(i, j int) bool { return g.Members[i].Key < g.Members[j].Key })
	tuples := make([]keV3Stat, len(g.Members))
	if baseline {
		i := 0
		if err := md.walk.eachLine(func(line string) error {
			w, err := parseKEV3WalkLine(line, r.WalkFormat, true)
			if err != nil {
				return err
			}
			if i >= len(g.Members) || w.Status != "ok" || w.Stat == nil {
				return errors.New("walk line is extra or not ok")
			}
			m := &g.Members[i]
			if w.NFD != norm.NFD.String(m.Key) || w.Size != m.Size || w.MD5 != m.ETag {
				return fmt.Errorf("walk line for %q does not prove its manifest size and MD5", m.Key)
			}
			m.NFD, m.SHA256, tuples[i] = []byte(w.NFD), w.SHA256, *w.Stat
			i++
			return nil
		}); err != nil {
			return g, err
		}
		if i != len(g.Members) {
			return g, fmt.Errorf("gate walk proves %d of %d keys", i, len(g.Members))
		}
	}
	st, err := readKEV3ReceiptDir(read, "stat", statDir)
	if err != nil {
		return g, err
	}
	if pin, ok := keV3Walkers[st.r.WalkFormat]; !ok || st.r.WalkerSHA != pin {
		return g, errors.New("stat receipt is not a pinned walker's (walk_format stat-v2 or stat-v3 under its walker)")
	}
	if st.verifiedAt.Before(md.verifiedAt) {
		return g, errors.New("stat receipt is older than the MD5 walk")
	}
	lines, err := keV3StatLines(st)
	if err != nil {
		return g, err
	}
	kept := g.Members[:0]
	for i, m := range g.Members {
		w, ok := lines[m.Key]
		why := ""
		switch {
		case !baseline:
			why = "no_stat_baseline"
		case !ok:
			why = "stat_absent"
		case w.Status != "ok":
			why = "stat_" + w.Status
		case w.Size != m.Size:
			why = "stat_size"
		case *w.Stat != tuples[i]:
			why = "stat_changed"
		}
		if why != "" {
			g.Rehash = append(g.Rehash, keV3Drop{m.Key, m.Size, why})
			continue
		}
		m.NFD = []byte(w.NFD)
		kept = append(kept, m)
	}
	g.Members = kept
	g.ReceiptSHA, g.ManifestSHA, g.WalkSHA, g.WalkerSHA, g.Format, g.VerifiedAt = md.rec.sha, md.manifest.sha, md.walk.sha,
		r.WalkerSHA, r.WalkFormat, md.verifiedAt
	g.StatReceiptSHA, g.StatWalkSHA, g.StatVerifiedAt = st.rec.sha, st.walk.sha, st.verifiedAt
	return g, nil
}

// keV3StatLines checks a stat receipt whole (one well-formed walk line per manifest key, in key order, for the NFD form
// of exactly that key) and returns each key's line.
func keV3StatLines(st keV3ReceiptDir) (map[string]keV3WalkLine, error) {
	var keys []string
	if err := st.manifest.eachLine(func(line string) error {
		c := strings.Split(line, "\t")
		if len(c) < 2 || len(c) > 3 || !norm.NFC.IsNormalString(c[0]) {
			return fmt.Errorf("stat manifest row %q: want key, size[, etag]", line)
		}
		keys = append(keys, c[0])
		return nil
	}); err != nil {
		return nil, err
	}
	sort.Strings(keys)
	for i := 1; i < len(keys); i++ {
		if keys[i] == keys[i-1] {
			return nil, fmt.Errorf("stat manifest repeats %q", keys[i])
		}
	}
	if len(keys) != st.r.ManifestKeys {
		return nil, fmt.Errorf("stat manifest holds %d keys, its receipt %d", len(keys), st.r.ManifestKeys)
	}
	out := make(map[string]keV3WalkLine, len(keys))
	i := 0
	if err := st.walk.eachLine(func(line string) error {
		w, err := parseKEV3WalkLine(line, st.r.WalkFormat, false)
		if err != nil {
			return err
		}
		if i >= len(keys) || w.NFD != norm.NFD.String(keys[i]) {
			return errors.New("stat walk line is extra or out of key order")
		}
		out[keys[i]] = w
		i++
		return nil
	}); err != nil {
		return nil, err
	}
	if i != len(keys) {
		return nil, fmt.Errorf("stat walk answers %d of %d keys", i, len(keys))
	}
	return out, nil
}

// keV3MaxAge checks a reviewed --gate-max-age: given, positive, and within keV3GateMaxAge.
func keV3MaxAge(d time.Duration) error {
	if d <= 0 || d > keV3GateMaxAge {
		return fmt.Errorf("--gate-max-age %s must be given, positive and at most %s", d, keV3GateMaxAge)
	}
	return nil
}

// keV3Fresh refuses a gate whose stat receipt was verified longer than maxAge ago, or in the future (beyond a minute
// of clock skew). The MD5 receipt has no age cap: the stat receipt proves its bytes unchanged since.
func keV3Fresh(g keV3Gate, maxAge time.Duration) error {
	age := clock().Sub(g.StatVerifiedAt)
	if age < -time.Minute || age > maxAge {
		return fmt.Errorf("gate stat receipt verified at %s is not within %s of now", g.StatVerifiedAt.Format(time.RFC3339), maxAge)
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
