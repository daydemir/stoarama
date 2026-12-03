package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// manifestRow is one key to delete with the facts it was judged on, including
// the survivor that holds its bytes and the SHA-256 those bytes were read as.
type manifestRow struct {
	Key      string       `json:"key"`
	Size     int64        `json:"size"`
	ETag     string       `json:"etag"`
	MTime    int64        `json:"mtime"`
	Class    class        `json:"class"`
	Reason   string       `json:"reason"`
	SHA256   string       `json:"sha256"`
	Survivor *survivorRef `json:"survivor"`
}

type tally struct {
	Objects int64   `json:"objects"`
	Bytes   int64   `json:"bytes"`
	TB      float64 `json:"tb"`
}

func (t *tally) add(size int64) {
	t.Objects++
	t.Bytes += size
	t.TB = float64(t.Bytes) / 1e12
}

type summary struct {
	Bucket     string            `json:"bucket"`
	Inputs     map[string]string `json:"inputs_sha256"`
	RecentFrom string            `json:"recent_from"`
	Release    string            `json:"release"`
	// UnlockedSurvivorsAck records the pinned unlocked-mode acknowledgement the
	// plan was taken under, empty when the plan required a bucket lock.
	UnlockedSurvivorsAck string `json:"unlocked_survivors_ack,omitempty"`
	// NASSurvivorBasis records --nas-survivor-basis the plan was taken under:
	// empty under the --nas-max-age freshness rule, "inventory" under the
	// owner's name-and-size proof. A delete under another basis is a different
	// proof of the same manifest and must not reuse it.
	NASSurvivorBasis string `json:"nas_survivor_basis,omitempty"`
	// KERawCoverAnalysis records the KE raw cover plan digest this plan analysed,
	// and KERawCoverRows how many KE raw rows it reported. The class is PLANNING
	// ONLY: a manifest naming one is refused by delete, so this is a record of
	// what a reviewer should inspect, never an authorisation.
	KERawCoverAnalysis string                      `json:"ke_raw_cover_analysis,omitempty"`
	KERawCoverRows     int                         `json:"ke_raw_cover_rows,omitempty"`
	Listed             tally                       `json:"listed"`
	Delete           tally                       `json:"delete"`
	Protected        tally                       `json:"protected"`
	ByClass          map[class]*tally            `json:"by_class"`
	ByReason         map[class]map[string]*tally `json:"by_class_reason"`
	ManifestSHA256   string                      `json:"manifest_sha256"`
}

func runPlan(args []string) error {
	fs := flag.NewFlagSet("plan", flag.ExitOnError)
	var files ruleFiles
	files.register(fs)
	snapshot := fs.String("snapshot", "", "listing TSV from r2prune list")
	out := fs.String("out", "", "new output directory")
	fs.Parse(args)
	if *snapshot == "" || *out == "" {
		return errors.New("--snapshot and --out are required")
	}
	in := newInputSet()
	adm, err := loadAdmission(in, files)
	if err != nil {
		return err
	}
	// A plan classifies a KE raw against the same pinned analysis delete will
	// refuse, so a planned KE row is exactly the row delete names as not
	// executable, never a different one.
	r, err := files.loadWithKECover(in, adm)
	if err != nil {
		return err
	}
	if err := adm.locked.checkBucket(r.Bucket, ""); err != nil {
		return err
	}
	if err := os.Mkdir(*out, 0o700); err != nil {
		return err
	}
	sum := summary{Bucket: r.Bucket, RecentFrom: files.recentFrom, Release: files.release, ByClass: map[class]*tally{}, ByReason: map[class]map[string]*tally{}}
	if adm.unlocked {
		// Pinned in the plan: a delete under a different acknowledgement (or
		// none) is a different proof and must not reuse this manifest.
		sum.UnlockedSurvivorsAck = files.unlockedAck
	}
	// The NAS survivor basis is pinned the same way: the freshness rule and the
	// inventory proof are two different proofs of one manifest.
	sum.NASSurvivorBasis = r.NASBasis
	// The KE raw cover analysis is recorded by digest so a reviewer can see
	// exactly which plan produced the class. It authorises nothing: delete
	// refuses every manifest naming the class.
	if adm.keCoverAnalysisEnabled() {
		sum.KERawCoverAnalysis = adm.kePlan.sha
	}
	if sum.Inputs, err = files.digests(in); err != nil {
		return err
	}
	snap, err := in.file(*snapshot)
	if err != nil {
		return err
	}
	sum.Inputs["snapshot"] = snap.sha
	if r.Outputs, err = scanOutputSizes(snap, r.OutputKeys); err != nil {
		return err
	}
	classified, err := os.OpenFile(filepath.Join(*out, "classified.tsv"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer classified.Close()
	cw := bufio.NewWriterSize(classified, 1<<20)
	var rows []manifestRow
	var keRows []keAnalysisRow
	err = eachSnapshot(snap.data, func(o object) error {
		c, reason := r.decide(o)
		var survivor *survivorRef
		var sha string
		// The KE raw cover class is not a delete class, so it takes admit's own
		// path rather than a shortcut: admitKECover is reached only through admit,
		// which applies the live roster, the K-own-key hold and the allowed-prefix
		// rule first. A KE analysis that skipped those would report a rostered or
		// out-of-prefix key as eligible, which is the 428 case.
		if c == keRawCoverClass {
			if pc, held := adm.admit(r, o, c); held {
				c, reason = pc, admissionReason[pc]
			}
		}
		if c.deletes() {
			// A delete class alone is not enough: the keep-list admission must
			// also hold, or the key is protected and never enters the manifest.
			if pc, held := adm.admit(r, o, c); held {
				c, reason = pc, admissionReason[pc]
			} else {
				sha, _ = adm.candidateSHA(o)
				// An old-generation retirement carries no survivor row at all:
				// the object is retired, not duplicated, so there is no copy to
				// name here or to HEAD before the wire. A lineage delete is the
				// same: the output is not on the NAS, so its sources' rows are
				// its proof and no copy of the output is named either.
				if adm.retireWithoutSurvivor(o.Key, c) || c == deleteWindow20dLineageOnNAS {
					survivor = nil
				} else if _, ok := adm.survivors[o.Key]; ok {
					s := adm.survivors[o.Key].Survivor
					survivor = &s
				}
			}
		}
		sum.Listed.add(o.Size)
		if sum.ByClass[c] == nil {
			sum.ByClass[c], sum.ByReason[c] = &tally{}, map[string]*tally{}
		}
		sum.ByClass[c].add(o.Size)
		if sum.ByReason[c][reason] == nil {
			sum.ByReason[c][reason] = &tally{}
		}
		sum.ByReason[c][reason].add(o.Size)
		if c == keRawCoverClass {
			// Planning only: report the row and its proof, but never write it into
			// the delete manifest. A manifest can therefore not contain a KE raw at
			// all, which is what makes delete's refusal a second, independent guard
			// rather than the only one.
			//
			// The row is a retained, protected object like any other: it counts in
			// Protected with its own verified SHA so the plan's accounting adds up
			// (Listed = Delete + Protected) and a reviewer sees the digest that was
			// actually checked. A missing SHA is a failure, not an empty field.
			sha, ok := adm.candidateSHA(o)
			row, rowOK := adm.keRawRow(o.Key)
			if !ok || !rowOK {
				c, reason = protectCandidateUnverified, admissionReason[protectCandidateUnverified]
			} else if hc, hreason := adm.keHourBound(r, *row.Hour); hc != "" {
				// The hour must be the catalogue's complete ordered membership
				// before any of its rows may be reported. A partial, duplicate,
				// reordered or mismatched hour protects every raw it names.
				c, reason = hc, hreason
			} else {
				sum.Protected.add(o.Size)
				sum.KERawCoverRows++
				keRows = append(keRows, keAnalysisRow{
					Key: o.Key, Size: o.Size, ETag: o.ETag, SHA256: sha,
					OutputKey: row.Part.OutputKey, OutputSize: row.Part.OutputSize,
					ProofSHA256: row.Hour.ProofSHA256,
					Ordinal: row.Ordinal, ProofCount: row.Count,
					Reason: reason,
				})
				_, err := fmt.Fprintf(cw, "%s\t%d\t%s\t%s\n", o.Key, o.Size, c, reason)
				return err
			}
		}
		if c.deletes() {
			sum.Delete.add(o.Size)
			rows = append(rows, manifestRow{Key: o.Key, Size: o.Size, ETag: o.ETag, MTime: o.MTime,
				Class: c, Reason: reason, SHA256: sha, Survivor: survivor})
		} else {
			sum.Protected.add(o.Size)
		}
		_, err := fmt.Fprintf(cw, "%s\t%d\t%s\t%s\n", o.Key, o.Size, c, reason)
		return err
	})
	if err != nil {
		return err
	}
	if err := cw.Flush(); err != nil {
		return err
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Key < rows[j].Key })
	// The KE raw cover analysis is written beside the plan, never into it. A
	// reviewer reads it to see the exact candidates and their proof; delete
	// refuses any manifest naming the class, and the plan's manifest holds none.
	if len(keRows) > 0 {
		sort.Slice(keRows, func(i, j int) bool { return keRows[i].Key < keRows[j].Key })
		if err := writeKEAnalysis(filepath.Join(*out, "ke-cover-analysis.jsonl"), keRows); err != nil {
			return err
		}
	}
	if sum.ManifestSHA256, err = writeManifest(filepath.Join(*out, "delete-manifest.jsonl"), rows); err != nil {
		return err
	}
	data, err := json.MarshalIndent(sum, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(*out, "summary.json"), append(data, '\n'), 0o600)
}

func writeManifest(path string, rows []manifestRow) (string, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	w := bufio.NewWriterSize(io.MultiWriter(f, h), 1<<20)
	enc := json.NewEncoder(w)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			return "", err
		}
	}
	if err := w.Flush(); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), f.Sync()
}

// eachSnapshot walks a listing's bytes once: a duplicate key is an error, so no
// key can be judged twice from two different rows.
func eachSnapshot(data []byte, fn func(object) error) error {
	seen := map[string]bool{}
	return eachTSVData("snapshot", data, 4, func(c []string) error {
		size, err := strconv.ParseInt(c[1], 10, 64)
		if err != nil {
			return err
		}
		mtime, err := strconv.ParseInt(c[3], 10, 64)
		if err != nil {
			return err
		}
		if seen[c[0]] || strings.TrimSpace(c[0]) == "" {
			return fmt.Errorf("duplicate or empty key %q", c[0])
		}
		seen[c[0]] = true
		return fn(object{Key: c[0], Size: size, ETag: c[2], MTime: mtime})
	})
}

// scanOutputSizes records the listed size of every coverage output key found
// in the listing being decided: plan's snapshot, or delete's fresh listing.
func scanOutputSizes(listing sourceFile, want map[string]bool) (map[string]int64, error) {
	out := map[string]int64{}
	if len(want) == 0 {
		return out, nil
	}
	err := eachSnapshot(listing.data, func(o object) error {
		if want[o.Key] {
			out[o.Key] = o.Size
		}
		return nil
	})
	return out, err
}

// fileSHA256 hashes a file in one pass. Pinned inputs go through inputSet
// instead, so their digest and their parsed bytes are the same read.
func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
