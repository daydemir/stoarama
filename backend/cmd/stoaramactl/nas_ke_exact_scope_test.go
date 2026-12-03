package main

import (
	"bytes"
	"compress/gzip"
	"testing"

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

func TestNASKEExactScopeReportBindsKSnapshot(t *testing.T) {
	report := api.NASKEExactScopeReport{EligibleDays: 1, EligibleClips: 2, EligibleBytes: 300}
	one, err := nasKEExactScopeReportSHA(report, []byte("pinned K"))
	if err != nil {
		t.Fatal(err)
	}
	two, err := nasKEExactScopeReportSHA(report, []byte("changed K"))
	if err != nil || one == two {
		t.Fatalf("dry-run digest did not bind K snapshot: %v", err)
	}
	report.EligibleClips++
	three, err := nasKEExactScopeReportSHA(report, []byte("pinned K"))
	if err != nil || one == three {
		t.Fatalf("dry-run digest did not bind report: %v", err)
	}
}
