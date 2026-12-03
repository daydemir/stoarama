package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKEArchiveOwnerPrefixProtection(t *testing.T) {
	const prefix = "joined/ke-no-clock-e5-20261130/"
	path := filepath.Join(t.TempDir(), "protect.tsv")
	if err := os.WriteFile(path, []byte("owner_keep_prefix\t"+prefix+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var r rules
	if err := r.loadDBProtect(mustFile(t, path)); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{prefix + "objects/" + strings.Repeat("a", 64) + ".mp4", prefix + "proofs/" + strings.Repeat("a", 64) + ".json", prefix + "guard-probe/test.bin"} {
		got, reason := r.decideClass(object{Key: key, Size: 10})
		if got != protectKeepEverything || reason != "db:owner_keep_prefix" {
			t.Fatalf("%s: %s %s", key, got, reason)
		}
	}
}
