package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestExactRepairProtectionRejectsStale(t *testing.T) {
	const pin = "reviewed"
	sum := sha256.Sum256([]byte("repaired/a\nrepaired/b\n"))
	keySHA := hex.EncodeToString(sum[:])
	keys := map[string]bool{"repaired/a": true, "repaired/b": true}
	proof, err := verifyRepairProtection(keys, pin+":2", pin, 2, keySHA)
	if err != nil {
		t.Fatal(err)
	}
	if proof.permits([]string{"joined/recovery-keep20pad-20261202/objects/a.mp4"}) == nil || proof.permits([]string{"joined/recovery-keep20-gen3-20261203/objects/a.mp4"}) == nil || proof.permits([]string{"repaired/a"}) == nil || proof.permits([]string{"repaired/c"}) != nil {
		t.Fatal("exact key hold not enforced")
	}
	for _, x := range []struct {
		keys     map[string]bool
		sentinel string
	}{
		{keys, ""}, {keys, "stale:2"}, {keys, pin + ":1"}, {map[string]bool{"repaired/a": true}, pin + ":2"},
		{map[string]bool{"repaired/a": true, "repaired/c": true}, pin + ":2"},
	} {
		if _, err = verifyRepairProtection(x.keys, x.sentinel, pin, 2, keySHA); err == nil {
			t.Fatal("stale or partial protection accepted")
		}
	}
	// The real provider adapter refuses before dereferencing its S3 client:
	// a valid old plan or direct call with no complete proof cannot send DELETE.
	if _, _, err = (store{}).DeleteObjects(context.Background(), []string{"unrelated"}); err == nil {
		t.Fatal("stale store permitted wire")
	}
	if _, _, err = (store{repairProof: proof}).DeleteObjects(context.Background(), []string{"repaired/b"}); err == nil {
		t.Fatal("permanent exact hold permitted wire")
	}
}

func TestExactRepairProtectionLoaderRefusesOldOrIncompleteExport(t *testing.T) {
	for _, tc := range []struct {
		body    string
		wantErr bool
	}{
		{"owner_keep_prefix\traw/stream/1/\n", false},
		{"owner_keep_key\trepaired/a\n", true},
		{"owner_keep_scope\t" + repairManifestSHA + ":5037\n", true},
		{"owner_keep_scope\t" + repairManifestSHA + ":5037\nowner_keep_key\trepaired/a\n", true},
		{"owner_keep_key\trepaired/a\nowner_keep_key\trepaired/a\n", true},
	} {
		path := writeFile(t, t.TempDir(), "protect.tsv", tc.body)
		src, err := newInputSet().file(path)
		if err != nil {
			t.Fatal(err)
		}
		r := &rules{Keys: map[string]keyRule{}}
		err = r.loadDBProtect(src)
		if (err != nil) != tc.wantErr {
			t.Fatal("unexpected loader outcome", err)
		}
		if r.repairProof.permits(nil) == nil {
			t.Fatal("stale export admitted provider deletion")
		}
	}
}
