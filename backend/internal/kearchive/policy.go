// Package kearchive registers proof-backed clockless KE outputs as archive
// evidence only. It has no storage writer, delivery or survivor capability.
package kearchive

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"slices"
	"strings"
)

const (
	Prefix                         = "joined/ke-no-clock-e5-20261130/"
	Bucket                         = "stoarama"
	Kind                OutputKind = "ke_no_clock_e5_archive"
	CloudRelease                   = "73e5cc3a312b9005598c8c3f4a8c700086b3eb1b"
	CloudInstrument                = "droplet-x86-20261202"
	MacInstrument                  = "mac-homebrew-9.0.2_1"
	IncidentManifestSHA            = "93dada4351e59e5f7b58c6da5433e106f108596155a63d3e474101668ab559fe"
	IncidentJournalSHA             = "7bc999f36024dce62022a05ceb110d178e59ba062abfdf749c7d00c941b30609"
	IncidentReadbackSHA            = "3b3ee86e1dabf8c2a3d95e7bf2782af8c0d5b87881008bcaff80a0c8719c8fbb"
	MaxBundleBytes                 = 64 << 20
	MaxReceiptBytes                = 4 << 20
	MaxProofBytes                  = 4 << 20
	MaxUnits                       = 64
	MaxSources                     = 4096
	MaxParts                       = 2048
	MaxProofTotal                  = 64 << 20
	MaxPut                         = int64(5<<30 - 5<<20)
)

//go:embed policy/instruments.json
var instrumentPolicyBytes []byte

//go:embed policy/incident.json
var incidentPolicyBytes []byte

//go:embed policy/incident-journal.jsonl
var incidentJournalBytes []byte

type OutputKind string

var shaRE = regexp.MustCompile("^[0-9a-f]{64}$")
var md5RE = regexp.MustCompile("^[0-9a-f]{32}$")
var unitRE = regexp.MustCompile(`^[1-9][0-9]*-[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}[+-][0-9]{4}-[1-9][0-9]*$`)

func Digest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func ValidSHA(s string) bool { return shaRE.MatchString(s) }
func AllowedRecording(id int64) bool {
	return slices.Contains([]int64{328, 337, 349, 352, 355, 401, 407, 408, 410, 411, 418, 428, 431, 432, 434}, id)
}

type RuleBound struct {
	PerJoinUpperPct float64 `json:"per_join_upper_pct"`
	SkipsJoined     int     `json:"skips_joined"`
	Skips           int     `json:"skips"`
	ControlsJoined  int     `json:"controls_joined"`
	Controls        int     `json:"controls"`
}
type InstrumentRecord struct {
	ID          string            `json:"id"`
	Fingerprint map[string]string `json:"fingerprint"`
	RuleBound   RuleBound         `json:"rule_bound"`
}
type policyDoc struct {
	Schema            string                     `json:"schema"`
	InstrumentRecords map[string]json.RawMessage `json:"instrument_records"`
	Releases          map[string]string          `json:"releases"`
	E5SHA             string                     `json:"e5_sha256"`
	ClassifierSHA     string                     `json:"classifier_sha256"`
	BuilderSHA        string                     `json:"builder_sha256"`
	JoinAuthority     json.RawMessage            `json:"join_authority"`
	NonActions        []string                   `json:"explicit_non_actions"`
}
type incidentDoc struct {
	Schema      string   `json:"schema"`
	ManifestSHA string   `json:"manifest_sha256"`
	JournalSHA  string   `json:"journal_sha256"`
	ReadbackSHA string   `json:"readback_sha256"`
	Keys        []string `json:"keys"`
	ClipIDs     []int64  `json:"clip_ids"`
	UnitIDs     []string `json:"unit_ids"`
}
type Policy struct {
	doc      policyDoc
	incident incidentDoc
}

func LoadPolicy() (Policy, error) {
	var p Policy
	if err := strictJSON(instrumentPolicyBytes, &p.doc); err != nil {
		return p, err
	}
	if err := strictJSON(incidentPolicyBytes, &p.incident); err != nil {
		return p, err
	}
	if p.doc.Schema != "stoarama.ke-archive.registration-policy.v1" || len(p.doc.Releases) != 1 || p.doc.Releases[CloudRelease] != CloudInstrument ||
		len(p.doc.InstrumentRecords) != 2 || !ValidSHA(p.doc.E5SHA) || !ValidSHA(p.doc.ClassifierSHA) || !ValidSHA(p.doc.BuilderSHA) {
		return p, errors.New("invalid fixed archive instrument policy")
	}
	for _, name := range []string{CloudInstrument, MacInstrument} {
		var r InstrumentRecord
		if err := json.Unmarshal(p.doc.InstrumentRecords[name], &r); err != nil {
			return p, err
		}
		want := RuleBound{0.081730, 90, 414, 37, 47}
		if name == MacInstrument {
			want = RuleBound{0.080094, 88, 414, 37, 47}
		}
		if r.ID != name || r.RuleBound != want || len(r.Fingerprint) != 8 || r.Fingerprint["e5_sha256"] != p.doc.E5SHA {
			return p, errors.New("invalid fixed archive bound")
		}
	}
	i := p.incident
	if i.Schema != "stoarama.ke-archive.permanent-incident-deny.v1" || i.ManifestSHA != IncidentManifestSHA || i.JournalSHA != IncidentJournalSHA ||
		i.ReadbackSHA != IncidentReadbackSHA || Digest(incidentJournalBytes) != IncidentJournalSHA {
		return p, errors.New("incident denylist provenance mismatch")
	}
	keys := map[string]bool{}
	ids := map[int64]bool{}
	units := map[string]bool{}
	lines := bytes.Split(bytes.TrimSpace(incidentJournalBytes), []byte("\n"))
	for _, line := range lines {
		var row struct {
			ClipIDs []int64  `json:"clip_ids"`
			Key     string   `json:"key"`
			States  []string `json:"states"`
			UnitID  string   `json:"unit_id"`
		}
		if err := strictJSON(line, &row); err != nil {
			return p, err
		}
		hash := strings.TrimSuffix(strings.TrimPrefix(row.Key, Prefix+"objects/"), ".mp4")
		if !ValidSHA(hash) || row.Key != MediaKey(hash) || !unitRE.MatchString(row.UnitID) {
			return p, errors.New("invalid incident journal key")
		}
		keys[row.Key] = true
		keys[ProofKey(hash)] = true
		units[row.UnitID] = true
		for _, id := range row.ClipIDs {
			if id <= 0 {
				return p, errors.New("invalid incident source ID")
			}
			ids[id] = true
		}
	}
	if len(lines) != 15 || len(keys) != 30 || len(ids) != 97 || len(units) != 4 || len(i.Keys) != 30 || len(i.ClipIDs) != 97 || len(i.UnitIDs) != 4 ||
		!slices.IsSorted(i.Keys) || !slices.IsSorted(i.ClipIDs) || !slices.IsSorted(i.UnitIDs) {
		return p, errors.New("incident denylist size mismatch")
	}
	for _, k := range i.Keys {
		if !keys[k] {
			return p, errors.New("incident key mismatch")
		}
		delete(keys, k)
	}
	for _, id := range i.ClipIDs {
		if !ids[id] {
			return p, errors.New("incident source mismatch")
		}
		delete(ids, id)
	}
	for _, u := range i.UnitIDs {
		if !units[u] {
			return p, errors.New("incident unit mismatch")
		}
		delete(units, u)
	}
	return p, nil
}
func MediaKey(sha string) string           { return Prefix + "objects/" + sha + ".mp4" }
func ProofKey(sha string) string           { return Prefix + "proofs/" + sha + ".json" }
func (p Policy) DeniedKey(key string) bool { return slices.Contains(p.incident.Keys, key) }
func (p Policy) DeniedClip(id int64) bool  { return slices.Contains(p.incident.ClipIDs, id) }
func (p Policy) DeniedUnit(id string) bool { return slices.Contains(p.incident.UnitIDs, id) }

func (p Policy) instrument(release string, raw json.RawMessage, tools Tools) (InstrumentRecord, error) {
	var r InstrumentRecord
	name, ok := p.doc.Releases[release]
	if !ok || tools.Revision != release || tools.Instrument != name || !equalJSON(raw, p.doc.InstrumentRecords[name]) {
		return r, errors.New("unapproved archive producer release, instrument or bound")
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return r, err
	}
	if !reflect.DeepEqual(tools.fingerprint(), r.Fingerprint) {
		return r, errors.New("producer fingerprint differs from exact registry")
	}
	return r, nil
}

// Reject duplicate names even inside preserved raw evidence, not just unknown
// fields on typed records. Exact bytes, bounded by caller, are retained.
func strictJSON(data []byte, dest any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var walk func(int) error
	walk = func(depth int) error {
		if depth > 64 {
			return errors.New("JSON nesting exceeds limit")
		}
		t, err := d.Token()
		if err != nil {
			return err
		}
		switch t {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return err
				}
				name, ok := k.(string)
				if !ok || seen[name] {
					return errors.New("duplicate or invalid JSON field")
				}
				seen[name] = true
				if err := walk(depth + 1); err != nil {
					return err
				}
			}
			_, err = d.Token()
			return err
		case json.Delim('['):
			for d.More() {
				if err := walk(depth + 1); err != nil {
					return err
				}
			}
			_, err = d.Token()
			return err
		default:
			return nil
		}
	}
	if err := walk(0); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("trailing JSON value")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dest); err != nil {
		return fmt.Errorf("invalid archive evidence: %w", err)
	}
	return nil
}

func equalJSON(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}
