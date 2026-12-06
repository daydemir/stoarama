package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The offline export backstop: a nas_cleanup_hold row holds even when every typed V3 skip releases page_link,
// owner_keep_prefix and the survivor reservation for that key. Only the cleanup set itself is never skipped.
func TestKEV3OfflineHoldCleanupHoldSurvivesSkips(t *testing.T) {
	key := "managed/a.mp4"
	skip := keV3Skip{pageLink: map[string]bool{key: true}, ownerKeepPrefix: map[string]bool{key: true},
		transferred: map[string]bool{key: true}}
	r := &rules{Prefixes: []prefixRule{{Prefix: "managed/", Reason: "owner keep"}}}
	if got := keV3OfflineHold(key, map[string][]string{key: {"nas_cleanup_hold"}}, r, skip); got != "db:nas_cleanup_hold" {
		t.Fatalf("a cleanup hold a typed class released: %q", got)
	}
}

// A K row with a blank or missing source must refuse the whole roster: keV3KHeld reports a hold as its source, so a
// blank source would read as "no hold" and admit a held key, even ahead of a later holding row for the same key.
func TestKEV3KRowsRefusesBlankSource(t *testing.T) {
	held := `{"Key":"managed/a.mp4","Size":1,"ETag":"e","Source":"keep20"}`
	for name, first := range map[string]string{
		"blank":   `{"Key":"managed/a.mp4","Size":1,"ETag":"e","Source":""}`,
		"missing": `{"Key":"managed/a.mp4","Size":1,"ETag":"e"}`,
	} {
		p := filepath.Join(t.TempDir(), "k.jsonl")
		if err := os.WriteFile(p, []byte(first+"\n"+held+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		in := newInputSet()
		_, err := keV3KRows(func(_, path string) (sourceFile, error) { return in.file(path) }, []string{p})
		if err == nil || !strings.Contains(err.Error(), "bad K row") {
			t.Fatalf("%s source: want bad K row, got %v", name, err)
		}
	}
	p := filepath.Join(t.TempDir(), "k.jsonl")
	os.WriteFile(p, []byte(held+"\n"), 0o600)
	in := newInputSet()
	rows, err := keV3KRows(func(_, path string) (sourceFile, error) { return in.file(path) }, []string{p})
	if err != nil || keV3KHeld(rows["managed/a.mp4"], keV3Custody{Size: 1, ETag: "e"}, true, true) != "keep20" {
		t.Fatalf("a sourced K row must load and hold: %v %v", rows, err)
	}
}
