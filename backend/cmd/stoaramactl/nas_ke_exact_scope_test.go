package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/api"
)

func TestNASKEExactScopeRefusesOtherRoster(t *testing.T) {
	raw := []byte(nasKEExactScopeHeader + "\n1\t1\t1\t2026-10-10\t100\t" + nasKEExactScopeSHA + "\ta/b.mp4\n")
	for _, digest := range []string{"", nasKEExactScopeSHA, nasKESurvivorSHA(raw)} {
		if _, err := parseNASKEExactScope(raw, digest); err == nil {
			t.Fatal("unapproved scope accepted")
		}
	}
}

func TestNASKEExactScopeKeepRequiresBothExactReasons(t *testing.T) {
	rows := []nasKESurvivorRow{{Key: "joined/a"}, {Key: "joined/b"}}
	for _, test := range []struct {
		text string
		ok   bool
	}{
		{"joined/a\tke_stitched,k_roster\njoined/b\tk_roster,ke_stitched\n", true},
		{"joined/a\tke_stitched,k_roster\njoined/b\tke_stitched\n", false},
		{"joined/a\tke_stitched,k_roster\njoined/b\tk_roster\n", false},
		{"joined/a\tke_stitched,k_roster\njoined/ba\tke_stitched,k_roster\n", false},
		{"joined/a\tke_stitched,k_roster\njoined/a\tke_stitched,k_roster\njoined/b\tke_stitched,k_roster\n", false},
	} {
		var raw bytes.Buffer
		z := gzip.NewWriter(&raw)
		if _, err := z.Write([]byte(test.text)); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		if err := nasKEExactScopeKeep(raw.Bytes(), rows); (err == nil) != test.ok {
			t.Fatalf("keep=%q: %v, want ok=%t", test.text, err, test.ok)
		}
	}
}

func TestNASKEExactScopePreviewBindsExactReviewedFile(t *testing.T) {
	report := api.NASKEExactScopeReport{}
	for i := 0; i < nasKEExactScopeDays; i++ {
		clips := int64(1)
		bytes := int64(1)
		if i == 0 {
			clips = nasKEExactScopeClips - nasKEExactScopeDays + 1
			bytes = nasKEExactScopeBytes - nasKEExactScopeDays + 1
			report.EligibleDays, report.EligibleClips, report.EligibleBytes = 1, clips, bytes
		}
		d := api.NASKEExactScopeDay{StreamID: 78, Dir: fmt.Sprintf("fixture/%d", i), Date: "2026-10-10", Clips: clips, Bytes: bytes}
		if i != 0 {
			d.Refusal = "held"
		}
		report.Days = append(report.Days, d)
	}
	keep := []byte("pinned K")
	p := nasKEExactScopePreview{Phase: nasKEExactScopePreviewPhase, RosterSHA: nasKEExactScopeSHA,
		KeepSHA: nasKESurvivorSHA(keep), CoverSHA: nasKEExactScopeSHA, CoverKeys: nasKEExactScopeKeys,
		CohortSHA: nasKEExactScopeCohortSHA, LiveProof: nasKEExactScopeProofSHA,
		Authority:  nasKEExactScopeAuthority{Schema: "0320_nas_ke_raw_survivor.sql", SurvivorSHA: nasKEExactScopeSurvivorSHA, EndpointSHA: nasKEExactScopeSHA},
		ObservedAt: time.Now(), Report: report}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	digest := nasKESurvivorSHA(raw)
	if _, err := readNASKEExactScopePreview(raw, digest, keep); err != nil {
		t.Fatal(err)
	}
	if _, err := readNASKEExactScopePreview(raw, digest, []byte("changed K")); err == nil {
		t.Fatal("changed K accepted")
	}
	if _, err := readNASKEExactScopePreview(append(raw, '\n'), digest, keep); err == nil {
		t.Fatal("changed proof bytes accepted")
	}
	p.Report.EligibleBytes++
	changed, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readNASKEExactScopePreview(changed, nasKESurvivorSHA(changed), keep); err == nil {
		t.Fatal("invalid accounting accepted")
	}
	p.Report.EligibleBytes--
	p.Phase = "KE_SOURCE_SCOPE_LOADED"
	changed, err = json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readNASKEExactScopePreview(changed, nasKESurvivorSHA(changed), keep); err == nil {
		t.Fatal("non-preview accepted")
	}
}

func TestNASKEExactScopeCoverDigestBindsEveryIdentity(t *testing.T) {
	one := nasKESurvivorRow{Key: "joined/a", Size: 100, SHA256: nasKEExactScopeSHA, ETag: "abcdef"}
	prior, err := nasKEExactScopeCoverSHA([]nasKESurvivorRow{one})
	if err != nil {
		t.Fatal(err)
	}
	for _, changed := range []nasKESurvivorRow{
		{Key: "joined/b", Size: one.Size, SHA256: one.SHA256, ETag: one.ETag},
		{Key: one.Key, Size: one.Size + 1, SHA256: one.SHA256, ETag: one.ETag},
		{Key: one.Key, Size: one.Size, SHA256: nasKEExactScopeCohortSHA, ETag: one.ETag},
		{Key: one.Key, Size: one.Size, SHA256: one.SHA256, ETag: "different"},
	} {
		digest, err := nasKEExactScopeCoverSHA([]nasKESurvivorRow{changed})
		if err != nil || digest == prior {
			t.Fatalf("cover digest failed to bind identity: %v", err)
		}
	}
}
