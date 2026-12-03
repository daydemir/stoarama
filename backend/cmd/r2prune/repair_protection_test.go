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
	if proof.permits([]string{"repaired/a"}) == nil || proof.permits([]string{"repaired/c"}) != nil {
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
