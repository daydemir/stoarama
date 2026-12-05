package main

import (
	"strings"
	"testing"
)

func TestReadProfilePeerAndRelayPins(t *testing.T) {
	sha := strings.Repeat("a", 64)
	home, path, err := readProfilePeerPath(readProfileDurham, sha)
	if err != nil || home != "/Users/deniz" || path != "/Users/deniz/stoarama-keep20-fleet/bench-aaaaaaaaaaaa/stoaramactl.bin" {
		t.Fatal("Durham internal path differs")
	}
	if _, _, err := readProfilePeerPath("other", sha); err == nil {
		t.Fatal("foreign peer accepted")
	}
	if _, _, err := readProfilePeerPath(readProfileDurham, "invalid"); err == nil {
		t.Fatal("invalid pin accepted")
	}
	args, err := readProfileSSH(readProfileDurham, "/Users/jelly/.ssh/known_hosts", sha, "/usr/bin/shasum -a 256 "+path)
	if err != nil || args[len(args)-2] != "rolly@rollys-mac-mini" || !strings.Contains(args[len(args)-1], "deniz@durham-mac-mini") || !strings.Contains(args[len(args)-1], "StrictHostKeyChecking=yes") {
		t.Fatal("fixed relay pin absent")
	}
	if _, err := readProfileSSH(readProfileDurham, "/Users/jelly/.ssh/known_hosts", "invalid", "fixed"); err == nil {
		t.Fatal("relay pin ignored")
	}
	if _, err := readProfileSSH(readProfileDurham, "/Users/jelly/.ssh/known_hosts", sha, "'foreign'"); err == nil {
		t.Fatal("untrusted relay command accepted")
	}
	if !fleetReadWorkerEnvAllowed([]string{"HOME=/Users/deniz", "PATH=/usr/bin:/bin", "GOTRACEBACK=none"}) || fleetReadWorkerEnvAllowed([]string{"HOME=/Users/deniz", "PATH=/usr/bin:/bin", "GOTRACEBACK=none", "EXTRA=invalid"}) {
		t.Fatal("worker environment not confined")
	}
}
